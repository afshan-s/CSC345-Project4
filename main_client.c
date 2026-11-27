#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <pthread.h>

#define PORT_NUM 5555
#define BUFFER_SIZE 512
#define USERNAME_SIZE 50

/* store the socket used by the client threads */
typedef struct _ThreadArgs {
    int clisockfd;
} ThreadArgs;

/* recieve + display messages from server */
void *receive_messages(void *arg)
{
    ThreadArgs *args = (ThreadArgs *)arg;
    char buffer[BUFFER_SIZE];
    int n;

    while (1) {
        n = recv(args->clisockfd, buffer, sizeof(buffer) - 1, 0);

        if (n <= 0) {
            break;
        }

        buffer[n] = '\0';
        printf("%s", buffer);
        fflush(stdout);
    }

    return NULL;
}

/* keep sending until the entire message has been sent */
int send_all(int sockfd, const char *message, int length)
{
    int total_sent = 0;

    while (total_sent < length) {
        int n = send(sockfd, message + total_sent, 
                    length - total_sent, MSG_NOSIGNAL);

        if (n <= 0) {
            return -1;
        }

        total_sent += n;
    }

    return 0;
}

/* read a response from the server one line at a time */
int receive_line(int sockfd, char *buffer, int size)
{
    int total_received = 0;
    char ch;

    while (1) {
        int n = recv(sockfd, &ch, 1, 0);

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


/* read messages from user + send them to the server */
void *send_messages(void *arg)
{
    ThreadArgs *args = (ThreadArgs *)arg;
    char buffer[BUFFER_SIZE];

    while (fgets(buffer, sizeof(buffer), stdin) != NULL) {
        /* an empty message means the client wants to leave*/
        if (buffer[0] == '\n') {
            break;
        }

        if (send_all(args->clisockfd, buffer, strlen(buffer)) < 0) {
            perror("ERROR sending message");
            break;
        }
    }

    return NULL;
}

/* connect to the server + setup the client */
int main(int argc, char *argv[])
{
    int sockfd;
    struct sockaddr_in serv_addr;
    char username[USERNAME_SIZE + 1];
    char room_request[50];
    char response[BUFFER_SIZE];
    int room_number;
    int is_new_room = 0;

    pthread_t receive_thread;
    pthread_t send_thread;
    ThreadArgs args;
    int thread_status;

    if (argc != 2 && argc != 3) {
        printf("Usage: %s IP-address-of-server [room-number-or-new]\n", argv[0]);
        return 1;
    }

    sockfd = socket(AF_INET, SOCK_STREAM, 0);

    if (sockfd < 0) {
        perror("ERROR opening socket");
        return 1;
    }

    memset(&serv_addr, 0, sizeof(serv_addr));
    serv_addr.sin_family = AF_INET;
    serv_addr.sin_port = htons(PORT_NUM);

    if (inet_pton(AF_INET, argv[1], &serv_addr.sin_addr) <= 0) {
        fprintf(stderr, "Invalid server IP address.\n");
        close(sockfd);
        return 1;
    }

    if (connect(sockfd, (struct sockaddr *)&serv_addr, sizeof(serv_addr)) < 0) {
        perror("ERROR connecting to server");
        close(sockfd);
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
                    close(sockfd);
                    return 1;
                }
            }

        snprintf(room_request, sizeof(room_request), "%s\n", argv[2]); 
    }

    if(send_all(sockfd, room_request, strlen(room_request)) < 0) {
        perror("ERROR sending room request"); 
        close(sockfd); 
        return 1; 
    }

    /* receive the server's room confirmation */
    int n = receive_line(sockfd, response, sizeof(response)); 

    if(n <= 0) {
        fprintf(stderr, "ERROR recieving room response.\n"); 
        close(sockfd); 
        return 1; 
    }

    /* display available rooms when using the CP3 command */
    if (strcmp(response, "LIST") == 0) {
        printf("Server says following options are available:\n");

        while (1) {
            n = receive_line(sockfd, response, sizeof(response));

            if (n <= 0) {
                fprintf(stderr, "ERROR receiving room list.\n");
                close(sockfd);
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
            close(sockfd);
            return 1;
        }

        room_request[strcspn(room_request, "\r\n")] = '\0';

        if (strcmp(room_request, "new") == 0) {
            is_new_room = 1;
        }

        strcat(room_request, "\n");

        if (send_all(sockfd, room_request, strlen(room_request)) < 0) {
            perror("ERROR sending room selection");
            close(sockfd);
            return 1;
        }

        n = receive_line(sockfd, response, sizeof(response));

        if (n <= 0) {
            fprintf(stderr, "ERROR receiving room confirmation.\n");
            close(sockfd);
            return 1;
        }
    }
    else if (argc == 3 && strcmp(argv[2], "new") == 0) {
        is_new_room = 1;
    }

    if(strncmp(response, "OK ", 3) != 0) {
        fprintf(stderr, "%s\n", response); 
        close(sockfd); 
        return 1;
    }

    if(sscanf(response, "OK %d", &room_number) != 1 ||
        room_number <= 0) {
        fprintf(stderr, "ERROR invalid room confirmation.\n"); 
        close(sockfd); 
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
        close(sockfd);
        return 1;
    }

    if (strchr(username, '\n') == NULL) {
        int ch;
        while ((ch = getchar()) != '\n' && ch != EOF);
    }

    username[strcspn(username, "\r\n")] = '\0';

    if (username[0] == '\0') {
        printf("Username cannot be empty.\n");
        close(sockfd);
        return 1;
    }

    strcat(username, "\n");

    if (send_all(sockfd, username, strlen(username)) < 0) {
        perror("ERROR sending username");
        close(sockfd);
        return 1;
    }

    /* start seperate threads fr sending + recieving messages */
    args.clisockfd = sockfd;

    thread_status = pthread_create(&receive_thread, NULL, receive_messages, &args);

    if (thread_status != 0) {
        fprintf(stderr, "ERROR creating receive thread: %s\n", strerror(thread_status));
        close(sockfd);
        return 1;
    }

    thread_status = pthread_create(&send_thread, NULL, send_messages, &args);

    if (thread_status != 0) {
        fprintf(stderr, "ERROR creating send thread: %s\n", strerror(thread_status));
        close(sockfd);
        pthread_cancel(receive_thread);
        pthread_join(receive_thread, NULL);
        return 1;
    }

    pthread_join(send_thread, NULL);
    shutdown(sockfd, SHUT_WR);
    pthread_join(receive_thread, NULL);

    close(sockfd);
    return 0;

}