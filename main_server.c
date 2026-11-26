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

int receive_line(int sockfd, char *buffer, int size)
{
    int total_received = 0;
    char ch;

    while (total_received < size - 1) {
        int n = recv(sockfd, &ch, 1, 0);

        if (n <= 0) {
            return n;
        }

        if (ch == '\n') {
            break;
        }

        if (ch != '\r') {
            buffer[total_received] = ch;
            total_received++;
        }
    }

    buffer[total_received] = '\0';
    return total_received;
}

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
        snprintf(leave_message, sizeof(leave_message), 
                    "%s (%s) left the room!\n", 
                    client->username, client->ip_address); 
       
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

    n = receive_line(client->clisockfd, client->username, sizeof(client->username));

    if (n <= 0) {
        disconnect_client(client); 
        return NULL;
    }

    pthread_mutex_lock(&clients_mutex);

    char join_message[BUFFER_SIZE];

    snprintf(join_message, sizeof(join_message), "%s (%s) joined the chat room!\n", client->username, client->ip_address);

    broadcast(client->clisockfd, join_message);
    print_clients();

    pthread_mutex_unlock(&clients_mutex);

    while (1) {
        n = receive_line(client->clisockfd, buffer, sizeof(buffer));

        if (n <= 0) {
            break;
        }

        char chat_message[BUFFER_SIZE + 100];

        snprintf(chat_message, sizeof(chat_message), 
                    "[%s (%s)] %s\n",
                    client->username, client->ip_address, buffer);

        pthread_mutex_lock(&clients_mutex);
        broadcast(client->clisockfd, chat_message);
        pthread_mutex_unlock(&clients_mutex);
    }

    disconnect_client(client); 
    
    return NULL;

}
int main(void)
{
    int sockfd; 
    int status; 
    int reuse =1; 

    struct sockaddr_in serv_addr; 

    sockfd = socket(AF_INET, SOCK_STREAM, 0); 
    if(sockfd < 0){
        perror("ERROR open socket"); 
        return 1; 
    }
    setsockopt(sockfd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse)); 

    memset(&serv_addr, 0, sizeof(serv_addr)); 
    serv_addr.sin_family = AF_INET; 
    serv_addr.sin_addr.s_addr = INADDR_ANY; 
    serv_addr.sin_port = htons(PORT_NUM); 

    status = bind(sockfd, (struct sockaddr *)&serv_addr, sizeof(serv_addr)); 
    if(status < 0){
        perror("Error on binding"); 
        close(sockfd); 
        return 1; 
    }
    status = listen(sockfd, MAX_CLIENTS); 
    if(status < 0){
        perror("Error on listen"); 
        close(sockfd); 
        return 1; 
    }

    printf("Chat server is running on port %d..\n", PORT_NUM); 
    
    while(1)
    {
        struct sockaddr_in cli_addr; 
        socklen_t clen = sizeof(cli_addr);
        int newsockfd; 

        newsockfd = accept(sockfd, (struct sockaddr *)&cli_addr, &clen);

        if(newsockfd < 0){
            perror("ERROR on accept"); 
            continue; 
        }

        CLIENT* new_client = malloc(sizeof(CLIENT)); 
        if(new_client == NULL){
            perror("ERROR allocating client"); 
            close(newsockfd); 
            continue; 
        }

        memset(new_client, 0, sizeof(CLIENT)); 
        new_client->clisockfd = newsockfd; 
        new_client-> color = -1; 

        inet_ntop(AF_INET, &cli_addr.sin_addr, new_client->ip_address, sizeof(new_client->ip_address)); 
        pthread_mutex_lock(&clients_mutex); 

        if(client_count >= MAX_CLIENTS){
            pthread_mutex_unlock(&clients_mutex); 
            printf("Maximum number of clients reached. Connection rejected.\n"); 
            close(newsockfd); 
            free(new_client); 
            continue; 
        }
        
        add_client(new_client); 
        print_clients(); 

        pthread_mutex_unlock(&clients_mutex); 

        pthread_t tid; 
        
        int thread_status = pthread_create(&tid, NULL, handle_client, new_client);

        if(thread_status != 0){
            fprintf(stderr, "Error creating client thread: %s\n", strerror(thread_status));

            pthread_mutex_lock(&clients_mutex); 
            close(newsockfd); 
            remove_client(new_client); 
            print_clients(); 
            pthread_mutex_unlock(&clients_mutex); 

            continue; 
        }
        pthread_detach(tid);
    }
    close(sockfd); 
    return 0; 

}

