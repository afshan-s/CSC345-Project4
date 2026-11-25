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

void remove_client(CLIENT *client)
{
    CLIENT *current = head;
    CLIENT *previous = NULL;

    while (current != NULL) {
        if (current == client) {
            if (previous == NULL) {
                head = current->next;
            } else {
                previous->next = current->next;
            }
            
            client_count--;
            free(current);
            break;
        }

        previous = current;
        current = current->next;
    }
}

int send_all(int sockfd, const char *message, int length)
{
    int total_sent = 0;

    while (total_sent < length) {
        int n = send(sockfd, message + total_sent, length - total_sent, MSG_NOSIGNAL);

        if (n <= 0) {
            return -1;
        }

        total_sent += n;
    }

    return 0;
}

void broadcast(int fromfd, const char *message)
{
    CLIENT *current = head;

    while (current != NULL) {
        if (current->clisockfd != fromfd) {
            send_all(current->clisockfd, message, strlen(message));
        }

        current = current->next;
    }
}

void disconnect_client(CLIENT* client)
{
    char leave_message[BUFFER_SIZE];

    pthread_mutex_lock(&clients_mutex); 

    if(client->username[0] != '\0'){
        snprintf(leave_message, sizeof(leave_message), "%s(%s) left the room!", client-> username, client-> ip_address); 
       
        broadcast (client->clisockfd, leave_message); 
    }

    close(client->clisockfd); 
    remove_client(client); 
    print_clients(); 

    pthread_mutex_unlock(&clients_mutex);
}

void *handle_client(void *arg)
{
    CLIENT *client = (CLIENT *)arg;
    char buffer[BUFFER_SIZE];
    int n;

    n = recv(client->clisockfd, client->username, sizeof(client->username) - 1, 0);

    if (n <= 0) {
        disconnect_client(client); 
        return NULL;
    }
    client->username[n] = '\0';
    client->username[strcspn(client->username, "\r\n")] = '\0';

    pthread_mutex_lock(&clients_mutex);

    char join_message[BUFFER_SIZE];

    snprintf(join_message, sizeof(join_message), "%s (%s) joined the chat room!\n", client->username, client->ip_address);

    broadcast(client->clisockfd, join_message);
    print_clients();

    pthread_mutex_unlock(&clients_mutex);

    while (1) {
        memset(buffer, 0, sizeof(buffer));

        n = recv(client->clisockfd, buffer, sizeof(buffer) - 1, 0);

        if (n <= 0 || buffer[0] == '\0') {
            break;
        }

        buffer[n] = '\0';

        pthread_mutex_lock(&clients_mutex);
        broadcast(client->clisockfd, buffer);
        pthread_mutex_unlock(&clients_mutex);
    }
    disconnect_client(client); 
    
    return NULL;

}


