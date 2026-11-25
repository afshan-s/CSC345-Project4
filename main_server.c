#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <pthread.h>

#define PORT_NUM 1004
#define MAX_CLIENTS 100
#define BUFFER_SIZE 512

typedef struct _CLIENT {
    int clisockfd;
    char username[50];
    char ip_address [INET_ADDRSTRLEN];
    int color;
    struct _CLIENT *next;
} CLIENT;

CLIENT *head = NULL;
int client_count = 0;
pthread_mutex_t clients_mutex = PTHREAD_MUTEX_INITIALIZER;

void add_client(CLIENT *new_client)
{
    new_client->next = NULL;

    if (head == NULL) {
        head = new_client;
    } else {
        CLIENT *current = head;

        while (current->next != NULL) {
            current = current->next;
        }

        current->next = new_client;
    }
    client_count++;
}

void print_clients(void)
{
    CLIENT *current = head;

    printf("\n--- Connected Clients (%d) ---\n", client_count);

    while (current != NULL) {
        if (current->username[0] == '\0') {
            printf("IP: %s (waiting for username)\n", current->ip_address);
        } else {
            printf("%s (%s)\n", current->username, current->ip_address);
        }

        current = current->next;
    }

    printf("-----------------------------------\n");
    fflush(stdout);
}



