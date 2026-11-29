#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <sys/select.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <pthread.h>
#include <libssh/libssh.h>
#include <fcntl.h>
#include <sys/stat.h>

#define PORT_NUM 5555
#define TRANSFER_PORT 5556
#define BUFFER_SIZE 512
#define USERNAME_SIZE 50

/* store info for a file transfer */
typedef struct _TransferArgs {
    ssh_session session;
    ssh_channel channel;
    char token[33];
    char file_name[256];
    int is_sender;
    char host[256];
    char ssh_user[USERNAME_SIZE + 1];
    char password[256];
} TransferArgs;

typedef struct _PendingTransfer {
    int transfer_id;
    char file_name[256];
    struct _PendingTransfer *next;
} PendingTransfer;

int send_all(ssh_channel channel, const char *message, int length);
int send_transfer_token(ssh_channel channel, const char *token);
void *file_transfer_worker(void *arg);
void process_server_line(ssh_channel channel, char *line,
                        PendingTransfer **pending,
                        const char *host, const char *ssh_user,
                        const char *password);

/* open a separate SSH connection for file transfers */
int open_transfer_channel(TransferArgs *args)
{
    args->session = ssh_new();

    if (args->session == NULL) {
        return -1;
    }

    ssh_options_set(args->session, SSH_OPTIONS_HOST, args->host);
    ssh_options_set(args->session, SSH_OPTIONS_USER, args->ssh_user);

    if (ssh_connect(args->session) != SSH_OK) {
        ssh_free(args->session);
        return -1;
    }

    if (ssh_session_is_known_server(args->session) != SSH_KNOWN_HOSTS_OK) {
        ssh_disconnect(args->session);
        ssh_free(args->session);
        return -1;
    }

    int auth_result = ssh_userauth_password(
        args->session, NULL, args->password);

    memset(args->password, 0, sizeof(args->password));

    if (auth_result != SSH_AUTH_SUCCESS) {
        ssh_disconnect(args->session);
        ssh_free(args->session);
        return -1;
    }

    args->channel = ssh_channel_new(args->session);

    if (args->channel == NULL) {
        ssh_disconnect(args->session);
        ssh_free(args->session);
        return -1;
    }

    if (ssh_channel_open_forward(args->channel, "127.0.0.1",
                                 TRANSFER_PORT, "127.0.0.1", 0) != SSH_OK) {
        ssh_channel_free(args->channel);
        ssh_disconnect(args->session);
        ssh_free(args->session);
        return -1;
    }

    return 0;
}

/* close a separate file-transfer SSH connection */
void close_transfer_channel(TransferArgs *args)
{
    if (args->channel != NULL) {
        ssh_channel_close(args->channel);
        ssh_channel_free(args->channel);
        args->channel = NULL;
    }

    if (args->session != NULL) {
        ssh_disconnect(args->session);
        ssh_free(args->session);
        args->session = NULL;
    }
}

/* handle sending or receiving a file in a separate thread */
void *file_transfer_worker(void *arg)
{
    TransferArgs *args = (TransferArgs *)arg;
    int file_fd = -1;
    int success = 0;
    struct stat file_info;
    char buffer[BUFFER_SIZE];

    if (args->is_sender) {
        file_fd = open(args->file_name, O_RDONLY);

        if (file_fd < 0) {
            perror("Could not open file");
            free(args);
            return NULL;
        }

        if (fstat(file_fd, &file_info) < 0 || file_info.st_size < 0) {
            perror("Could not get file size");
            close(file_fd);
            free(args);
            return NULL;
        }

    } else {
        if (strchr(args->file_name, '/') != NULL ||
            strcmp(args->file_name, ".") == 0 ||
            strcmp(args->file_name, "..") == 0) {
            printf("Invalid file name.\n");
            free(args);
            return NULL;
        }

        file_fd = open(args->file_name, O_WRONLY | O_CREAT | O_EXCL, 0600);

        if (file_fd < 0) {
            printf("Cannot receive file. File already exists or cannot be created.\n");
            free(args);
            return NULL;
        }
    }

    if (open_transfer_channel(args) != SSH_OK) {
        printf("Could not open secure file transfer connection.\n");

        close(file_fd);

        if (!args->is_sender) {
            unlink(args->file_name);
        }

        free(args);
        return NULL;
    }

    if (send_transfer_token(args->channel, args->token) != SSH_OK) {
        printf("Could not start file transfer.\n");
        close(file_fd);
        close_transfer_channel(args);

        if (!args->is_sender) {
            unlink(args->file_name);
        }

        free(args);
        return NULL;
    }

    if (args->is_sender) {
        /* send the expected file size before the file contents */
        char size_header[22];

        snprintf(size_header, sizeof(size_header), "%020llu\n",
                 (unsigned long long)file_info.st_size);

        if (send_all(args->channel, size_header, 21) != SSH_OK) {
            printf("File transfer failed: %s\n", args->file_name);
        } else {
            unsigned long long remaining =
                (unsigned long long)file_info.st_size;

            success = 1;

            /* send exactly the number of bytes recorded in the header */
            while (remaining > 0) {
                int amount = sizeof(buffer);

                if (remaining < (unsigned long long)amount) {
                    amount = (int)remaining;
                }

                ssize_t n = read(file_fd, buffer, amount);

                if (n <= 0) {
                    success = 0;
                    break;
                }

                if (send_all(args->channel, buffer, (int)n) != SSH_OK) {
                    success = 0;
                    break;
                }

                remaining -= (unsigned long long)n;
            }

            if (success) {
                if (ssh_channel_send_eof(args->channel) != SSH_OK) {
                    success = 0;
                }
            }
        }

    } else {
        /* receive the expected file size */
        char size_header[22];
        int received = 0;

        while (received < 21) {
            int n = ssh_channel_read(args->channel,
                                     size_header + received,
                                     21 - received, 0);

            if (n <= 0) {
                break;
            }

            received += n;
        }

        if (received == 21 && size_header[20] == '\n') {
            unsigned long long expected_size = 0;
            int valid_header = 1;

            /* check that the header contains only digits */
            for (int i = 0; i < 20; i++) {
                if (size_header[i] < '0' || size_header[i] > '9') {
                    valid_header = 0;
                    break;
                }
            }

            if (valid_header) {
                size_header[20] = '\0';
                expected_size = strtoull(size_header, NULL, 10);

                unsigned long long remaining = expected_size;
                success = 1;

                /* receive exactly the expected number of bytes */
                while (remaining > 0) {
                    int amount = sizeof(buffer);

                    if (remaining < (unsigned long long)amount) {
                        amount = (int)remaining;
                    }

                    int n = ssh_channel_read(args->channel,
                                             buffer, amount, 0);

                    if (n <= 0) {
                        success = 0;
                        break;
                    }

                    int written = 0;

                    while (written < n) {
                        ssize_t w = write(file_fd,
                                          buffer + written,
                                          n - written);

                        if (w <= 0) {
                            success = 0;
                            break;
                        }

                        written += (int)w;
                    }

                    if (!success) {
                        break;
                    }

                    remaining -= (unsigned long long)n;
                }

                /* make sure the sender has finished sending */
                if (success) {
                    int extra = ssh_channel_read(args->channel,
                                                 buffer, 1, 0);

                    if (extra != 0) {
                        success = 0;
                    }
                }
            }
        }
    }

    close(file_fd);
    close_transfer_channel(args);

    if (success) {
        if (args->is_sender) {
            printf("File transfer sent: %s\n", args->file_name);
        } else {
            printf("File transfer received: %s\n", args->file_name);
        }
    } else {
        printf("File transfer failed: %s\n", args->file_name);

        if (!args->is_sender) {
            unlink(args->file_name);
        }
    }

    free(args);
    return NULL;
}

/* process file-transfer messages from the server */
void process_server_line(ssh_channel channel, char *line,
                         PendingTransfer **pending,
                         const char *host, const char *ssh_user,
                         const char *password)
{
    int transfer_id;
    char file_name[256];
    char token[33];
    char sender_name[50];

    /* remember a file transfer requested by this client */
    if (sscanf(line, "[TRANSFER-PENDING] %d %255s",
               &transfer_id, file_name) == 2) {

        PendingTransfer *item = malloc(sizeof(PendingTransfer));

        if (item == NULL) {
            fprintf(stderr, "ERROR storing pending transfer.\n");
            return;
        }

        item->transfer_id = transfer_id;
        snprintf(item->file_name, sizeof(item->file_name),
                 "%s", file_name);

        item->next = *pending;
        *pending = item;

        printf("File request sent. Waiting for receiver.\n");
        return;
    }

    /* start sending a file after the receiver accepts */
    if (sscanf(line, "[TRANSFER-ACCEPTED] %d %32s",
               &transfer_id, token) == 2) {

        PendingTransfer **current = pending;

        while (*current != NULL &&
               (*current)->transfer_id != transfer_id) {
            current = &(*current)->next;
        }

        if (*current == NULL) {
            printf("Could not find pending transfer %d.\n", transfer_id);
            return;
        }

        PendingTransfer *item = *current;
        *current = item->next;

        TransferArgs *args = calloc(1, sizeof(TransferArgs));

        if (args == NULL) {
            fprintf(stderr, "ERROR preparing sender transfer.\n");
            free(item);
            return;
        }

        args->is_sender = 1;

        snprintf(args->file_name, sizeof(args->file_name),
                 "%s", item->file_name);
        snprintf(args->token, sizeof(args->token), "%s", token);
        snprintf(args->host, sizeof(args->host), "%s", host);
        snprintf(args->ssh_user, sizeof(args->ssh_user), "%s", ssh_user);
        snprintf(args->password, sizeof(args->password), "%s", password);

        free(item);

        pthread_t tid;

        if (pthread_create(&tid, NULL, file_transfer_worker, args) != 0) {
            fprintf(stderr, "ERROR starting sender transfer thread.\n");
            free(args);
            return;
        }

        pthread_detach(tid);
        return;
    }

    /* handle an incoming file request */
    if (sscanf(line, "[FILE-REQUEST] %d %49s %255s %32s",
               &transfer_id, sender_name, file_name, token) == 4) {

        char answer[20];
        char response[BUFFER_SIZE];
        TransferArgs *args = NULL;
        char choice = 'N';

        printf("\n%s wants to send you %s. Accept? (Y/N): ",
               sender_name, file_name);
        fflush(stdout);

        if (fgets(answer, sizeof(answer), stdin) != NULL) {
            choice = answer[0];
        }

        if (choice == 'Y' || choice == 'y') {

            if (strchr(file_name, '/') != NULL ||
                strcmp(file_name, ".") == 0 ||
                strcmp(file_name, "..") == 0 ||
                access(file_name, F_OK) == 0) {

                printf("Cannot receive file. Invalid filename or file already exists.\n");
                choice = 'N';

            } else {
                args = calloc(1, sizeof(TransferArgs));

                if (args == NULL) {
                    fprintf(stderr, "ERROR preparing receiver transfer.\n");
                    choice = 'N';
                } else {
                    args->is_sender = 0;

                    snprintf(args->file_name, sizeof(args->file_name),
                             "%s", file_name);
                    snprintf(args->token, sizeof(args->token),
                             "%s", token);
                    snprintf(args->host, sizeof(args->host),
                             "%s", host);
                    snprintf(args->ssh_user, sizeof(args->ssh_user),
                             "%s", ssh_user);
                    snprintf(args->password, sizeof(args->password),
                             "%s", password);
                }
            }
        }

        snprintf(response, sizeof(response), "[ACCEPT] %d %c\n",
                 transfer_id,
                 (choice == 'Y' || choice == 'y') ? 'Y' : 'N');

        if (send_all(channel, response, strlen(response)) < 0) {
            free(args);
            return;
        }

        /* start the receiver thread after sending the acceptance */
        if (args != NULL) {
            pthread_t tid;

            if (pthread_create(&tid, NULL,
                               file_transfer_worker, args) != 0) {
                fprintf(stderr, "ERROR starting receiver transfer thread.\n");
                free(args);
            } else {
                pthread_detach(tid);
            }
        }

        return;
    }

    /* display ordinary chat messages */
    printf("%s\n", line);
    fflush(stdout);
}

/* receive and send chat messages through the SSH channel */
void handle_chat(ssh_channel channel, const char *host,
                 const char *ssh_user, const char *password)
{
    char buffer[BUFFER_SIZE];
    char line[BUFFER_SIZE];
    int line_length = 0;
    fd_set read_fds;
    struct timeval timeout;
    int n;
    int ready;
    PendingTransfer *pending = NULL;

    while (1) {
        n = ssh_channel_poll_timeout(channel, 0, 0);

        if (n == SSH_EOF || n == SSH_ERROR) {
            break;
        }

        if (n > 0) {
            n = ssh_channel_read(channel, buffer, sizeof(buffer), 0);

            if (n <= 0) {
                break;
            }

            for (int i = 0; i < n; i++) {
                if (buffer[i] == '\n') {
                    line[line_length] = '\0';

                    process_server_line(channel, line, &pending,
                                        host, ssh_user, password);

                    line_length = 0;
                } else if (line_length < BUFFER_SIZE - 1) {
                    line[line_length++] = buffer[i];
                }
            }
        }

        FD_ZERO(&read_fds);
        FD_SET(STDIN_FILENO, &read_fds);

        timeout.tv_sec = 0;
        timeout.tv_usec = 100000;

        ready = select(STDIN_FILENO + 1, &read_fds, NULL, NULL, &timeout);

        if (ready < 0) {
            perror("ERROR checking keyboard input");
            break;
        }

        if (ready > 0) {
            if (fgets(buffer, sizeof(buffer), stdin) == NULL) {
                break;
            }

            if (buffer[0] == '\n') {
                break;
            }

            if (send_all(channel, buffer, strlen(buffer)) < 0) {
                fprintf(stderr, "ERROR sending chat message.\n");
                break;
            }
        }
    }

    while (pending != NULL) {
        PendingTransfer *next = pending->next;
        free(pending);
        pending = next;
    }
}

/* send all data through the SSH channel */
int send_all(ssh_channel channel, const char *message, int length)
{
    int total_sent = 0;

    while (total_sent < length) {
        int n = ssh_channel_write(channel, message + total_sent, 
                                    length - total_sent);
        
        if ( n <= 0) {
            return -1;
        }

        total_sent += n;
    }

    return 0;
}

/* receive all data through SSH channel */
int receive_all(ssh_channel channel, char *buffer, int length)
{
    int total_received = 0;

    while (total_received < length) {
        int n = ssh_channel_read(channel, buffer + total_received,
                                    length - total_received, 0);

        if (n <= 0) {
            return -1;
        }

        total_received += n;
    }

    return 0;
}

/* send the transfer tokens to the server */
int send_transfer_token(ssh_channel channel, const char *token)
{
    char message[40];

    snprintf(message, sizeof(message), "%s\n", token);

    return send_all(channel, message, strlen(message));
}

/* read a response from the server one line at a time */
int receive_line(ssh_channel channel, char *buffer, int size)
{
    int total_received = 0;
    char ch;

    while (1) {
        int n = ssh_channel_read(channel, &ch, 1, 0);

        if (n <= 0) {
            return n;
        }

        if (ch == '\n') {
            break;
        }

        if (ch != '\r' && total_received < size - 1) {
            buffer[total_received] = ch;
            total_received++;
        }
    }

    buffer[total_received] = '\0';
    return total_received;
}

/* close the SSH channel + session */
void close_ssh(ssh_channel channel, ssh_session session)
{
    ssh_channel_close(channel);
    ssh_channel_free(channel);
    ssh_disconnect(session);
    ssh_free(session);
}

/* connect to the server + setup the client */
int main(int argc, char *argv[])
{
    ssh_session session;
    ssh_channel channel;
    char *password;
    const char *ssh_user;

    char username[USERNAME_SIZE + 1];
    char room_request[50];
    char response[BUFFER_SIZE];
    int room_number;
    int is_new_room = 0;

    if (argc != 2 && argc != 3) {
        printf("Usage: %s IP-address-of-server [room-number-or-new]\n", argv[0]);
        return 1;
    }

    /* create SSH session */
    session = ssh_new();

    if (session == NULL) {
        fprintf(stderr, "ERROR creating SSH session.\n");
        return 1;
    }

    /* use the server address + current Moose username */
    ssh_user = getenv("USER");

    if (ssh_user == NULL) {
        fprintf(stderr, "ERROR finding SSH username.\n");
        ssh_free(session);
        return 1;
    }

    ssh_options_set(session, SSH_OPTIONS_HOST, argv[1]);
    ssh_options_set(session, SSH_OPTIONS_USER, ssh_user);

    /* connect to SSH server */
    if (ssh_connect(session) != SSH_OK) {
        fprintf(stderr, "ERROR connecting through SSH: %s\n",
                    ssh_get_error(session));
        ssh_free(session);
        return 1;
    }

    /* verify SSH server's identity */
    if (ssh_session_is_known_server(session) != SSH_KNOWN_HOSTS_OK) {
        fprintf(stderr, "ERROR: SSH server is not recognized in known_hosts.\n");
        ssh_disconnect(session);
        ssh_free(session);
        return 1;
    }

    /* ask for MOOSE pwd without displaying */
    password = getpass("Moose password: ");

    if (password == NULL) {
        fprintf(stderr, "ERROR reading password.\n");
        ssh_disconnect(session);
        ssh_free(session);
        return 1;
    }

    /* authenticate with the SSH server */
    if (ssh_userauth_password(session, NULL, password) != SSH_AUTH_SUCCESS) {
        fprintf(stderr, "ERROR SSH authentication failed: %s\n",
                ssh_get_error(session));
        ssh_disconnect(session);
        ssh_free(session);
        return 1;
    }

    /* create SSH forwarding channel */
    channel = ssh_channel_new(session);

    if (channel == NULL) {
        fprintf(stderr, "ERROR creating SSH channel.\n");
        ssh_disconnect(session);
        ssh_free(session);
        return 1;
    }

    /* forwards chat traffic to the server's port 5555 */
    if (ssh_channel_open_forward(channel, "127.0.0.1", PORT_NUM,
                                "127.0.0.1", 0) != SSH_OK) {
        fprintf(stderr, "ERROR opening SSH for forwardign channel: %s\n",
                ssh_get_error(session));
        ssh_channel_free(channel);
        ssh_disconnect(session);
        ssh_free(session);
        return 1;
    }

    /* send the requested room to the server */
    if(argc == 2) {
        snprintf(room_request, sizeof(room_request), "list\n");
    }
    else {
        if (strcmp(argv[2], "new") != 0) {
            char *endptr;
            long requested_room = strtol(argv[2], &endptr, 10);

            if (endptr == argv[2] || *endptr != '\0' ||
                requested_room <= 0 || requested_room > 2147483647L) {
                    fprintf(stderr, "Invalid room number.\n");
                    close_ssh(channel, session);
                    return 1;
                }
            }

        snprintf(room_request, sizeof(room_request), "%s\n", argv[2]); 
    }

    if(send_all(channel, room_request, strlen(room_request)) < 0) {
        perror("ERROR sending room request"); 
        close_ssh(channel, session);
        return 1; 
    }

    /* receive the server's room confirmation */
    int n = receive_line(channel, response, sizeof(response)); 

    if(n <= 0) {
        fprintf(stderr, "ERROR recieving room response.\n"); 
        close_ssh(channel, session);
        return 1; 
    }

    /* display available rooms when using the CP3 command */
    if (strcmp(response, "LIST") == 0) {
        printf("Server says following options are available:\n");

        while (1) {
            n = receive_line(channel, response, sizeof(response));

            if (n <= 0) {
                fprintf(stderr, "ERROR receiving room list.\n");
                close_ssh(channel, session);
                return 1;
            }

            if (strcmp(response, "END") == 0) {
                break;
            }

            printf("%s\n", response);
        }

        printf("Choose the room number or type [new] to create a new room: ");
        fflush(stdout);

        if (fgets(room_request, sizeof(room_request), stdin) == NULL) {
            close_ssh(channel, session);
            return 1;
        }

        room_request[strcspn(room_request, "\r\n")] = '\0';

        if (strcmp(room_request, "new") == 0) {
            is_new_room = 1;
        }

        snprintf(response, sizeof(response), "%s\n", room_request);

        if (send_all(channel, response, strlen(response)) < 0) {
            perror("ERROR sending room selection");
            close_ssh(channel, session);
            return 1;
        }

        n = receive_line(channel, response, sizeof(response));

        if (n <= 0) {
            fprintf(stderr, "ERROR receiving room confirmation.\n");
            close_ssh(channel, session);
            return 1;
        }
    }
    else if (argc == 3 && strcmp(argv[2], "new") == 0) {
        is_new_room = 1;
    }

    if(strncmp(response, "OK ", 3) != 0) {
        fprintf(stderr, "%s\n", response); 
        close_ssh(channel, session);
        return 1;
    }

    if(sscanf(response, "OK %d", &room_number) != 1 ||
        room_number <= 0) {
        fprintf(stderr, "ERROR invalid room confirmation.\n"); 
        close_ssh(channel, session);
        return 1 ; 
    }

    /* display the assigned room number when creating a new room */
    if(is_new_room) {
        printf("Connected to %s with new room number %03d\n", argv[1], room_number); 
    }

    /* ask user for a username + send it to the server */
    printf("Type your user name: ");
    fflush(stdout);

    if (fgets(username, USERNAME_SIZE, stdin) == NULL) {
        close_ssh(channel, session);
        return 1;
    }

    if (strchr(username, '\n') == NULL) {
        int ch;
        while ((ch = getchar()) != '\n' && ch != EOF);
    }

    username[strcspn(username, "\r\n")] = '\0';

    if (username[0] == '\0') {
        printf("Username cannot be empty.\n");
        close_ssh(channel, session);
        return 1;
    }

    strcat(username, "\n");

    if (send_all(channel, username, strlen(username)) < 0) {
        perror("ERROR sending username");
        close_ssh(channel, session);
        return 1;
    }

    /* handle chat messages through SSH channel */
    handle_chat(channel, argv[1], ssh_user, password);

    close_ssh(channel, session);
    return 0;

}