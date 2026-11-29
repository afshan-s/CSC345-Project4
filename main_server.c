#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <pthread.h>
#include <time.h>
#include <errno.h>

#define PORT_NUM 5555
#define TRANSFER_PORT 5556
#define MAX_CLIENTS 100
#define BUFFER_SIZE 512

/* store information for each connected client */
typedef struct _CLIENT {
    int clisockfd;
    char username[50];
    char ip_address[INET_ADDRSTRLEN];
    int color;
    int room_number;

    struct _CLIENT *next;
} CLIENT;

/* store information about each active chat room */
typedef struct _ROOM {
    int room_number;
    struct _ROOM *next;
} ROOM;

/* keep track of individual file transfers */
typedef struct _TRANSFER {
    int transfer_id;
    CLIENT *sender;
    CLIENT *receiver;
    char sender_token[33];
    char receiver_token[33];
    int sender_fd;
    int receiver_fd;
    int accepted;
    pthread_cond_t ready;
    struct _TRANSFER *next;
} TRANSFER;

/* keep track of connected clients + recent room activity */
CLIENT *head = NULL;
ROOM *room_head = NULL;
int next_room_number = 1;
TRANSFER *transfer_head = NULL;
int next_transfer_id = 1;
pthread_mutex_t transfer_mutex = PTHREAD_MUTEX_INITIALIZER;
int client_count = 0;
pthread_mutex_t clients_mutex = PTHREAD_MUTEX_INITIALIZER;
char recent_activity[3][BUFFER_SIZE];
int activity_count = 0;
int receive_line(int sockfd, char *buffer, int size);

/* find a room using its room number*/
ROOM *find_room(int room_number){
    ROOM *current = room_head; 

    while(current != NULL){
        if(current->room_number ==room_number){
            return current; 
        }

        current = current->next; 
    }

    return NULL; 
}

/* find an active file tranfer using its ID */
TRANSFER *find_transfer(int transfer_id)
{
    TRANSFER *current = transfer_head;

    while (current != NULL) {
        if (current->transfer_id == transfer_id) {
            return current;
        }

        current = current->next;
    }

    return NULL;
}

/* find a connected client using their username */
CLIENT *find_client_by_username(const char *username)
{
    CLIENT *current = head;

    while (current != NULL) {
        if (strcmp(current->username, username) == 0) {
            return current;
        }

        current = current->next;
    }

    return NULL;
}

/* find a transfer using its connection token */
TRANSFER *find_transfer_by_token(const char *token, int *is_sender)
{
    TRANSFER *current = transfer_head;

    while (current != NULL) {
        if (strcmp(current->sender_token, token) == 0) {
            *is_sender = 1;
            return current;
        }

        if (strcmp(current->receiver_token, token) == 0) {
            *is_sender = 0;
            return current;
        }

        current = current->next;
    }

    return NULL;
}

/* handle a new file-transfer connection */
void *handle_transfer_connection(void *arg)
{
    int sockfd = *(int *)arg;
    free(arg);

    char token[BUFFER_SIZE];
    int is_sender = 0;

    if (receive_line(sockfd, token, sizeof(token)) <= 0) {
        close(sockfd);
        return NULL;
    }

    pthread_mutex_lock(&transfer_mutex);

    TRANSFER *transfer = find_transfer_by_token(token, &is_sender);

    if (transfer == NULL || transfer->accepted != 1) {
        pthread_mutex_unlock(&transfer_mutex);
        close(sockfd);
        return NULL;
    }

    if (is_sender) {
        if (transfer->sender_fd != -1) {
            pthread_mutex_unlock(&transfer_mutex);
            close(sockfd);
            return NULL;
        }

        transfer->sender_fd = sockfd;
    } else {
        if (transfer->receiver_fd != -1) {
            pthread_mutex_unlock(&transfer_mutex);
            close(sockfd);
            return NULL;
        }

        transfer->receiver_fd = sockfd;
    }

    pthread_cond_broadcast(&transfer->ready);
    pthread_mutex_unlock(&transfer_mutex);

    return NULL;
    }

/* accept incoming file-transfer connections */
void *accept_transfer_connections(void *arg)
{
    int serverfd = *(int *)arg;

    while (1) {
        int newsockfd = accept(serverfd, NULL, NULL);

        if (newsockfd < 0) {
            continue;
        }

        int *clientfd = malloc(sizeof(int));

        if (clientfd == NULL) {
            close(newsockfd);
            continue;
        }

        *clientfd = newsockfd;

        pthread_t tid;

        if (pthread_create(&tid, NULL, 
                            handle_transfer_connection, clientfd) != 0) {
            close(newsockfd);
            free(clientfd);
            continue;
        }

        pthread_detach(tid);
    }

    return NULL;
}

/* generate a unique token for a file-transfer connection */
int generate_token(char *token)
{
    unsigned char bytes[16];
    const char hex[] = "0123456789abcdef";
    FILE *random_file = fopen("/dev/urandom", "rb");

    if (random_file == NULL) {
        return -1;
    }

    if (fread(bytes, 1, sizeof(bytes), random_file) != sizeof(bytes)) {
        fclose(random_file);
        return -1;
    }

    fclose(random_file);

    for (int i = 0; i < 16; i++) {
        token[i * 2] = hex[bytes[i] >> 4];
        token[i * 2 + 1] = hex[bytes[i] & 0x0F];
    }

    token[32] = '\0';
    return 0;
}

/* create a new room + assign it a unique number*/
int create_room(void)
{
    ROOM *new_room = malloc(sizeof(ROOM)); 

    if(new_room == NULL){
        return -1; 
    }

    new_room->room_number = next_room_number++; 
    new_room->next = room_head; 
    room_head = new_room; 

    return new_room->room_number; 
}

/* check whether a room still has connected clients*/
int room_has_clients(int room_number){
    CLIENT *current = head; 

    while(current != NULL){
        if(current->room_number == room_number){
            return 1; 
        }

        current = current->next; 
    }
    
    return 0; 
}

/* count the clients currently in a room */
int count_room_clients(int room_number)
{
    int count = 0;
    CLIENT *current = head;

    while (current != NULL) {
        if (current->room_number == room_number) {
            count++;
        }

        current = current->next;
    }

    return count;
}



/* remove a room when the last client disconnects*/
void remove_room_if_empty(int room_number)
{
    if(room_has_clients(room_number)) {
        return; 
    }

    ROOM *current = room_head; 
    ROOM *previous = NULL; 

    while(current != NULL) {
        if(current->room_number == room_number) {
            if(previous == NULL){
                room_head = current->next;
            } else {
                previous->next = current->next; 
        }

        free(current); 
        break; 
    }

    previous = current; 
    current = current->next; 
    }
}

/* read input from a client one line at a time */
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

/* give each client a color that's not already being used in its room */
int assign_color(int room_number)
{
    int color;
    int used;

    do {
        color = 16 + rand() % 216;
        used = 0;

        CLIENT *current = head;

        while (current != NULL) {
            if (current->room_number == room_number &&
                current->color == color) {
                used = 1;
                break;
            }

            current = current->next;
        }
    } while (used);

    return color;
}

/* add a new client to the end of the connected client list */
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

/* save the latest three join and leave events */
void add_activity(const char *message)
{
    if (activity_count < 3) {
        strcpy(recent_activity[activity_count], message);
        activity_count++;
    } else {
        strcpy(recent_activity[0], recent_activity[1]);
        strcpy(recent_activity[1], recent_activity[2]);
        strcpy(recent_activity[2], message);
    }
}


/* display the recent activity in the server terminal */
void print_activity(void)
{
    printf("RECENT ACTIVITY\n");

    if (activity_count == 0) {
        printf("No recent activity.\n");
    } else {
        for (int i = 0; i < activity_count; i++) {
            printf("%s\n", recent_activity[i]);
        }
    }

    printf("========================================================\n\n\n\n");

    fflush(stdout);
}

/* show the current clients + their usernames + IP addresses */
void print_clients(void)
{
    CLIENT *current = head;
    int position = 1;

    printf("========================================================\n");
    printf("CONNECTED CLIENTS (%d online)\n", client_count);
    printf("________________________________________________________\n");
    printf("#  | Username             | IP address       | Room\n");
    printf("________________________________________________________\n");

    while (current != NULL) {
        if (current->username[0] == '\0') {
            printf("%02d | %-20s | %-16s | %03d\n",
                   position, "Waiting for username",
                   current->ip_address, current->room_number);
        } else {
            printf("%02d | %-20s | %-16s | %03d\n",
                   position, current->username,
                   current->ip_address, current->room_number);
        }

        position++;
        current = current->next;
    }

    printf("--------------------------------------------------------\n");

    print_activity();
}


/* remove a disconnected client from the list */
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

/* keep sending until the entire message has been sent */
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

/* transfer file data from the sender to the receiver */
void *transfer_file(void *arg)
{
    TRANSFER *transfer = (TRANSFER *)arg;
    char buffer[BUFFER_SIZE];
    int sender_fd;
    int receiver_fd;

    pthread_mutex_lock(&transfer_mutex);

    while (transfer->accepted == 0) {
        pthread_cond_wait(&transfer->ready, &transfer_mutex);
    }

    if (transfer->accepted == 1) {
        struct timespec deadline;

        clock_gettime(CLOCK_REALTIME, &deadline);
        deadline.tv_sec += 60;

        while (transfer->accepted == 1 &&
               (transfer->sender_fd == -1 ||
                transfer->receiver_fd == -1)) {

            int result = pthread_cond_timedwait(
                &transfer->ready, &transfer_mutex, &deadline);

            if (result == ETIMEDOUT) {
                transfer->accepted = -1;
                break;
            }
        }
    }

    if (transfer->accepted == -1) {
        sender_fd = transfer->sender_fd;
        receiver_fd = transfer->receiver_fd;
        transfer->sender_fd = -1;
        transfer->receiver_fd = -1;

        TRANSFER **current = &transfer_head;

        while (*current != NULL && *current != transfer) {
            current = &(*current)->next;
        }

        if (*current == transfer) {
            *current = transfer->next;
        }

        pthread_mutex_unlock(&transfer_mutex);

        if (sender_fd != -1) close(sender_fd);
        if (receiver_fd != -1) close(receiver_fd);

        pthread_cond_destroy(&transfer->ready);
        free(transfer);
        return NULL;
    }

    sender_fd = transfer->sender_fd;
    receiver_fd = transfer->receiver_fd;

    pthread_mutex_unlock(&transfer_mutex);

    int n;

    while ((n = recv(sender_fd, buffer, sizeof(buffer), 0)) > 0) {
        if (send_all(receiver_fd, buffer, n) < 0) {
            break;
        }
    }

    shutdown(receiver_fd, SHUT_WR);

    pthread_mutex_lock(&transfer_mutex);

    transfer->sender_fd = -1;
    transfer->receiver_fd = -1;

    TRANSFER **current = &transfer_head;

    while (*current != NULL) {
        if (*current == transfer) {
            *current = transfer->next;
            break;
        }

        current = &(*current)->next;
    }

    pthread_mutex_unlock(&transfer_mutex);

    close(sender_fd);
    close(receiver_fd);

    pthread_cond_destroy(&transfer->ready);
    free(transfer);

    return NULL;
}

/* cancel active transfers when a client disconnects */
void cancel_transfers_for_client(CLIENT *client)
{
    pthread_mutex_lock(&transfer_mutex);

    TRANSFER *current = transfer_head;

    while (current != NULL) {
        if (current->sender == client || current->receiver == client) {
            current->accepted = -1;

            if (current->sender_fd != -1) {
                shutdown(current->sender_fd, SHUT_RDWR);
            }

            if (current->receiver_fd != -1) {
                shutdown(current->receiver_fd, SHUT_RDWR);
            }

            pthread_cond_broadcast(&current->ready);
        }

        current = current->next;
    }

    pthread_mutex_unlock(&transfer_mutex);
}

/* create and start a new file transfer */
TRANSFER *create_transfer(CLIENT *sender, CLIENT *receiver)
{
    TRANSFER *transfer = malloc(sizeof(TRANSFER));

    if (transfer == NULL) {
        return NULL;
    }

    transfer->sender = sender;
    transfer->receiver = receiver;
    transfer->sender_fd = -1;
    transfer->receiver_fd = -1;
    transfer->accepted = 0;

    if (generate_token(transfer->sender_token) != 0 ||
        generate_token(transfer->receiver_token) != 0) {
        free(transfer);
        return NULL;
    }

    if (pthread_cond_init(&transfer->ready, NULL) != 0) {
        free(transfer);
        return NULL;
    }

    pthread_mutex_lock(&transfer_mutex);

    transfer->transfer_id = next_transfer_id++;
    transfer->next = transfer_head;
    transfer_head = transfer;

    pthread_mutex_unlock(&transfer_mutex);

    pthread_t transfer_tid;


if (pthread_create(&transfer_tid, NULL, transfer_file, transfer) != 0) {
    pthread_mutex_lock(&transfer_mutex);

    TRANSFER **current = &transfer_head;

    while (*current != NULL && *current != transfer) {
        current = &(*current)->next;
    }

    if (*current == transfer) {
        *current = transfer->next;
    }

    pthread_mutex_unlock(&transfer_mutex);

        pthread_cond_destroy(&transfer->ready);
        free(transfer);
        return NULL;
    }

    pthread_detach(transfer_tid);

    return transfer;
}

/* handle a request to send a file to another client */
void handle_send_request(CLIENT *sender, char *command)
{
    char receiver_name[50];
    char file_name[256];
    const char *args_start;

    if (strncmp(command, "[SEND] ", 7) == 0) {
        args_start = command + 7;
    }
    else if (strncmp(command, "SEND ", 5) == 0) {
        args_start = command + 5;
    }
    else {
        args_start = "";
    }

    if (sscanf(args_start, "%49s %255s",
                receiver_name, file_name) != 2) {



        send_all(sender->clisockfd,
                 "Invalid command. Use: [SEND] username filename\n",
                 strlen("Invalid command. Use: [SEND] username filename\n"));
        return;
    }

    pthread_mutex_lock(&clients_mutex);

    CLIENT *receiver = find_client_by_username(receiver_name);

    if (receiver == NULL) {
        pthread_mutex_unlock(&clients_mutex);
        send_all(sender->clisockfd, "User not found.\n", 16);
        return;
    }

    if (receiver == sender || receiver->room_number != sender->room_number) {
        pthread_mutex_unlock(&clients_mutex);
        send_all(sender->clisockfd,
                 "File transfers are only allowed between other users in your room.\n",
                 strlen("File transfers are only allowed between other users in your room.\n"));
        return;
    }

    TRANSFER *transfer = create_transfer(sender, receiver);

    if (transfer == NULL) {
        pthread_mutex_unlock(&clients_mutex);
        send_all(sender->clisockfd,
                 "Could not start file transfer.\n", 31);
        return;
    }

    char receiver_message[BUFFER_SIZE];
    char pending_message[BUFFER_SIZE];

    snprintf(receiver_message, sizeof(receiver_message),
             "[FILE-REQUEST] %d %s %s %s\n",
             transfer->transfer_id, sender->username,
             file_name, transfer->receiver_token);

    snprintf(pending_message, sizeof(pending_message),
             "[TRANSFER-PENDING] %d %s\n",
             transfer->transfer_id, file_name);

    /* notify the sender that the request is pending */
    send_all(sender->clisockfd, pending_message, strlen(pending_message));

    /* send the file request to the receiver */
    send_all(receiver->clisockfd, receiver_message, strlen(receiver_message));

    pthread_mutex_unlock(&clients_mutex);
}

/* handle the receiver's response to a file request */
void handle_transfer_response(CLIENT *receiver, char *command)
{
    int transfer_id;
    char response;

    if (sscanf(command, "[ACCEPT] %d %c", &transfer_id, &response) != 2) {
        send_all(receiver->clisockfd, "Invalid transfer response.\n", 27);
        return;
    }

    pthread_mutex_lock(&clients_mutex);
    pthread_mutex_lock(&transfer_mutex);

    TRANSFER *transfer = find_transfer(transfer_id);

    if (transfer == NULL || transfer->receiver != receiver) {
        pthread_mutex_unlock(&transfer_mutex);
        pthread_mutex_unlock(&clients_mutex);
        send_all(receiver->clisockfd, "Transfer not found.\n", 20);
        return;
    }

    int sender_connected = 0;
    CLIENT *current = head;

    while (current != NULL) {
        if (current == transfer->sender) {
            sender_connected = 1;
            break;
        }

        current = current->next;
    }

    if (transfer->accepted != 0 || !sender_connected) {
        if (!sender_connected && transfer->accepted == 0) {
            transfer->accepted = -1;
            pthread_cond_broadcast(&transfer->ready);
        }

        pthread_mutex_unlock(&transfer_mutex);
        pthread_mutex_unlock(&clients_mutex);
        send_all(receiver->clisockfd, "Transfer is no longer available.\n", 33);
        return;
    }

    if (response == 'Y' || response == 'y') {
        transfer->accepted = 1;
        pthread_cond_broadcast(&transfer->ready);

        char sender_message[BUFFER_SIZE];

        snprintf(sender_message, sizeof(sender_message),
                 "[TRANSFER-ACCEPTED] %d %s\n",
                 transfer->transfer_id, transfer->sender_token);

        send_all(transfer->sender->clisockfd,
                 sender_message, strlen(sender_message));

        send_all(receiver->clisockfd, 
                "Transfer accepted.\n",
                 strlen("Transfer accepted.\n"));

    } else if (response == 'N' || response == 'n') {
        transfer->accepted = -1;
        pthread_cond_broadcast(&transfer->ready);

        send_all(receiver->clisockfd, 
                "Transfer rejected.\n",
                 strlen("Transfer rejected.\n"));

        send_all(transfer->sender->clisockfd,
                "Receiver rejected the file transfer.\n",
                 strlen("Receiver rejected the file transfer.\n"));

    } else {
        pthread_mutex_unlock(&transfer_mutex);
        pthread_mutex_unlock(&clients_mutex);
        
        send_all(receiver->clisockfd, 
                "Please enter Y or N.\n",
                strlen("Please enter Y or N.\n"));
        return;
    }

    pthread_mutex_unlock(&transfer_mutex);
    pthread_mutex_unlock(&clients_mutex);
}

/* send a message to everyone else in the same room */
void broadcast(int fromfd, int room_number, const char *message)
{
    CLIENT *current = head;

    while (current != NULL) {
        if (current->clisockfd != fromfd &&
            current->room_number == room_number) {
            send_all(current->clisockfd, message, strlen(message));
        }

        current = current->next;
    }
}

/* handle a client leaving + notify the remaining clients */
void disconnect_client(CLIENT *client)
{
    char leave_message[BUFFER_SIZE];

    int room_number = client->room_number;

    pthread_mutex_lock(&clients_mutex); 
    cancel_transfers_for_client(client);

    if(client->username[0] != '\0'){
        snprintf(leave_message, sizeof(leave_message), 
                    "\033[38;5;%dm%s (%s) left the room!\033[0m\n",
                    client->color, client->username, client->ip_address);

        char activity_message[BUFFER_SIZE];
        snprintf(activity_message, sizeof(activity_message),
                    "[-] %s (%s) left the room!",
                    client->username, client->ip_address);

        add_activity(activity_message);
        broadcast(client->clisockfd, room_number, leave_message);
    }

    close(client->clisockfd);
    remove_client(client);
    remove_room_if_empty(room_number);
    print_clients();

    pthread_mutex_unlock(&clients_mutex);
}

/* handle username setup + messages for an individual client */
void *handle_client(void *arg)
{
    CLIENT *client = (CLIENT *)arg;
    char buffer[BUFFER_SIZE];
    char room_request[50];
    char username[50];
    char response[BUFFER_SIZE];
    int n;
    int room_number;

    /* receive the requested room */
    n = receive_line(client->clisockfd, room_request, sizeof(room_request));

    if (n <= 0) {
        close(client->clisockfd);
        free(client);
        return NULL;
    }

    pthread_mutex_lock(&clients_mutex);

    /* check the client limit */
    if (client_count >= MAX_CLIENTS) {
        pthread_mutex_unlock(&clients_mutex);

        const char *error_message = "ERROR Maximum number of clients reached.\n";
        send_all(client->clisockfd, error_message, strlen(error_message));
        close(client->clisockfd);
        free(client);
        return NULL;
    }

    /* automatically create a room if none exist */
    if (strcmp(room_request, "list") == 0 && room_head == NULL) {
        room_number = create_room();
    }
    else if (strcmp(room_request, "list") == 0) {
        char room_list[BUFFER_SIZE * MAX_CLIENTS] = "LIST\n";
        char room_entry[100];
        ROOM *current_room = room_head;

        while (current_room != NULL) {

            int count = count_room_clients(current_room->room_number);

            snprintf(room_entry, sizeof(room_entry),
                    "Room %d: %d %s\n",
                     current_room->room_number,
                     count,
                     count == 1 ? "person" : "people");

            if (strlen(room_list) + strlen(room_entry) + 5 >= sizeof(room_list)) {
                break;
            }

            strcat(room_list, room_entry);
            current_room = current_room->next;
        }

        strcat(room_list, "END\n");

        pthread_mutex_unlock(&clients_mutex);

        if (send_all(client->clisockfd, room_list, strlen(room_list)) < 0) {
            close(client->clisockfd);
            free(client);
            return NULL;
        }

        /* receive the selected room */
        n = receive_line(client->clisockfd, room_request, sizeof(room_request));

        if (n <= 0) {
            close(client->clisockfd);
            free(client);
            return NULL;
        }

        pthread_mutex_lock(&clients_mutex);

        if (strcmp(room_request, "new") == 0) {
            room_number = create_room();
        }
        else {
            char *endptr;
            long requested_room = strtol(room_request, &endptr, 10);

            if (endptr == room_request || *endptr != '\0' ||
                requested_room <= 0 || requested_room > 2147483647L ||
                find_room((int)requested_room) == NULL) {
                room_number = -1;
            }
            else {
                room_number = (int)requested_room;
            }
        }
    }
    else if (strcmp(room_request, "new") == 0) {
        room_number = create_room();
    }
    else {
        char *endptr;
        long requested_room = strtol(room_request, &endptr, 10);

        if (endptr == room_request || *endptr != '\0' ||
            requested_room <= 0 || requested_room > 2147483647L ||
            find_room((int)requested_room) == NULL) {
            room_number = -1;
        } 
        else {
            room_number = (int)requested_room;
        }
    }

    if (room_number < 0) {
        pthread_mutex_unlock(&clients_mutex);

        const char *error_message = "ERROR Invalid room request.\n";
        send_all(client->clisockfd, error_message, strlen(error_message));
        close(client->clisockfd);
        free(client);
        return NULL;
    }  

    client->room_number = room_number;
    client->color = assign_color(room_number);

    add_client(client);
    print_clients();

    pthread_mutex_unlock(&clients_mutex);

    /* confirm the room connection */
    snprintf(response, sizeof(response), "OK %03d\n", room_number);
    send_all(client->clisockfd, response, strlen(response));

    /* receive the username */
    n = receive_line(client->clisockfd, username, sizeof(username));

    if (n <= 0) {
        disconnect_client(client);
        return NULL;
    }

    pthread_mutex_lock(&clients_mutex); 

    /* prevent duplicate usernames */
    if (find_client_by_username(username) != NULL) {
        pthread_mutex_unlock(&clients_mutex);

        send_all(client->clisockfd,
                "ERROR Username is already taken.\n",
                strlen("ERROR Username is already taken.\n"));

        disconnect_client(client);
        return NULL;
    }

    /* save the username entered by the client */
    strcpy(client->username, username);

    char join_message[BUFFER_SIZE];

    snprintf(join_message, sizeof(join_message),
                "\033[38;5;%dm%s (%s) joined the chat room!\033[0m\n",
                client->color, client->username, client->ip_address);

    broadcast(-1,room_number, join_message);

    char activity_message[BUFFER_SIZE];

    snprintf(activity_message, sizeof(activity_message),
                "[+] %s (%s) joined the chat room!",
                client->username, client->ip_address);

    add_activity(activity_message);
    print_clients();

    pthread_mutex_unlock(&clients_mutex);

    /* keep receiving + broadcasting messages until the client disconnects */
    while (1) {
        n = receive_line(client->clisockfd, buffer, sizeof(buffer));
        if (n <= 0) break;

    /* handle file tranfer requests seperately from chat messages */
    if (strncmp(buffer, "[SEND] ", 7) == 0 ||
        strncmp(buffer, "SEND ", 5) == 0) {
        handle_send_request(client, buffer);
        continue;
    }

    /* handle file transfer acceptance or rejection */
    if (strncmp(buffer, "[ACCEPT] ", 9) == 0) {
        handle_transfer_response(client, buffer);
        continue;
    }

        char chat_message[BUFFER_SIZE + 100];

        snprintf(chat_message, sizeof(chat_message), 
                    "\033[38;5;%dm[%s (%s)] %s\033[0m\n",
                    client->color, client->username, client->ip_address, buffer);

        pthread_mutex_lock(&clients_mutex);
        broadcast(client->clisockfd, room_number, chat_message);
        pthread_mutex_unlock(&clients_mutex);
    }

    disconnect_client(client); 
    
    return NULL;

}

/* set up the server + accept incoming client connections */
int main(void)
{
    int sockfd; 
    int transfer_sockfd;
    int status; 
    int reuse = 1; 

    struct sockaddr_in serv_addr; 
    struct sockaddr_in transfer_addr; 

    srand(time(NULL));

    /* create the server socket + prepare it for incoming connections */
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

    /* create the file-transfer server socket */
    transfer_sockfd = socket(AF_INET, SOCK_STREAM, 0);

    if (transfer_sockfd < 0) {
        perror("ERROR opening transfer socket");
        close(sockfd);
        return 1;
    }

    setsockopt(transfer_sockfd, SOL_SOCKET, SO_REUSEADDR,
                &reuse, sizeof(reuse));
    
    memset(&transfer_addr, 0, sizeof(transfer_addr));
    transfer_addr.sin_family = AF_INET;
    transfer_addr.sin_addr.s_addr = INADDR_ANY;
    transfer_addr.sin_port = htons(TRANSFER_PORT);

    status = bind(transfer_sockfd, 
                    (struct sockaddr *)&transfer_addr,
                    sizeof(transfer_addr));
    
    if (status < 0) {
        perror("ERROR binding transfer socket");
        close(transfer_sockfd);
        close(sockfd);
        return 1;
    }

    status = listen(transfer_sockfd, MAX_CLIENTS);

     if (status < 0) {
        perror("ERROR listening on transfer socket");
        close(transfer_sockfd);
        close(sockfd);
        return 1;
    }

    pthread_t transfer_tid;

    int thread_status = pthread_create(&transfer_tid, NULL,
                                        accept_transfer_connections,
                                        &transfer_sockfd);

    if (thread_status != 0) {
        fprintf(stderr, "Error creating transfer thread: %s\n",
                strerror(thread_status));
        close(transfer_sockfd);
        close(sockfd);
        return 1;
    }

    pthread_detach(transfer_tid);

    printf("CHAT SERVER\n");
    printf("PORT %d\n", PORT_NUM); 
    
    while(1) {
        struct sockaddr_in cli_addr; 
        socklen_t clen = sizeof(cli_addr);
        int newsockfd; 

        /* wait for a new client to connect */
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
        new_client->color = -1; 

        inet_ntop(AF_INET, &cli_addr.sin_addr, 
                    new_client->ip_address, sizeof(new_client->ip_address)); 
        
        pthread_t tid;

        /* give each connected client its own thread */
        int thread_status = pthread_create(&tid, NULL, handle_client, new_client);

        if (thread_status != 0) {
            fprintf(stderr, "Error creating client thread: %s\n",
                    strerror(thread_status));

                close(newsockfd);
                free(new_client);
                continue;
            }

        pthread_detach(tid);
    }

    close(sockfd);
    return 0;
}    