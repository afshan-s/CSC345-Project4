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

int main(int argc, char *argv[])
{
    int sockfd;
    struct sockaddr_in serv_addr;
    char username[USERNAME_SIZE];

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
        perror("ERROR) connecting to server");
        close(sockfd);
        return 1;
    }

    printf("Type your user name: ");
    fflush(stdout);

    if (fgets(username, sizeof(username), stdin) == NULL) {
        close(sockfd);
        return 1;
    }

    username[strcspn(username, "\r\n")] = '\0';

    if (username[0] == '\0') {
        printf("Username cannot be empty.\n");
        close(sockfd);
        return 1;
    }

    if (send(sockfd, username, strlen(username), 0) < 0) {
        perror("ERROR sending username");
        close(sockfd);
        return 1;
    }




    close(sockfd);
    return 0;
}