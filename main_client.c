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

/* recieve + send chat messages through the SSH channel */
void handle_chat(ssh_channel channel)
{
    char buffer[BUFFER_SIZE];
    fd_set read_fds;
    struct timeval timeout;
    int n;
    int ready;

    while (1) {
        /* check for incoming messages from the server */
        n = ssh_channel_poll_timeout(channel, 0, 0);

        if (n == SSH_EOF || n == SSH_ERROR) {
            break;
        }

        if (n > 0) {
            n = ssh_channel_read(channel, buffer, sizeof(buffer) - 1, 0);

            if (n <= 0) {
                break;
            }

            buffer[n] = '\0';
            printf("%s", buffer);
            fflush(stdout);
        }

        /* check whether the user has typed a message */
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
            if(fgets(buffer, sizeof(buffer), stdin) == NULL) {
                break;
            }

            /* an empty message = client wants to leave */
            if (buffer[0] == '\n') {
                break;
            }

            int total_sent = 0;
            int length = strlen(buffer);

            while (total_sent < length) {
                n = ssh_channel_write(channel, buffer + total_sent, 
                                        length - total_sent);
                
                if (n <= 0) {
                    fprintf(stderr, "ERROR sending message through SSH.\n");
                    return;
                }

                total_sent += n;
            }
        }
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

        strcat(room_request, "\n");

        if (send_all(channel, room_request, strlen(room_request)) < 0) {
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
    handle_chat(channel);

    close_ssh(channel, session);
    return 0;

}