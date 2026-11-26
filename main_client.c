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

typedef struct _ThreadArgs {
    int clisockfd;
} ThreadArgs;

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


void *send_messages(void *arg)
{
    ThreadArgs *args = (ThreadArgs *)arg;
    char buffer[BUFFER_SIZE];

    while (fgets(buffer, sizeof(buffer), stdin) != NULL) {
       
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

int main(int argc, char *argv[])
{
    int sockfd;
    struct sockaddr_in serv_addr;
    char username[USERNAME_SIZE + 1];

    pthread_t receive_thread;
    pthread_t send_thread;
    ThreadArgs args;
    int thread_status;

    if (argc != 2) {
        fprintf(stderr, "Usage: %s IP-address-of-server\n", argv[0]);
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

    printf("Type your user name: ");
    fflush(stdout);

    if (fgets(username, USERNAME_SIZE, stdin) == NULL) {
        close(sockfd);
        return 1;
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