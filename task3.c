#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <sys/epoll.h>
#include <signal.h>
#include <errno.h>
#include <ctype.h>

#define MAX_CLIENTS 4
#define MAX_EVENTS 10
#define MAX_CITIES 20
#define MSG_LENGTH 4

// Global variables for signal handling and state management
volatile sig_atomic_t keep_running = 1;
int server_fd = -1;
int epoll_fd = -1;
int clients[MAX_CLIENTS];

// City array: Index corresponds to city ID [1, 20]
// 0 = Greeks, 1 = Persians
int cities[MAX_CITIES + 1] = {0}; 

// Stage 3 & 4: Handle SIGINT (Control-C)
void handle_sigint(int sig) {
    keep_running = 0;
}

// Helper to remove a client and free up its slot
void remove_client(int client_fd) {
    if (client_fd < 0) return;
    
    // Remove from epoll
    epoll_ctl(epoll_fd, EPOLL_CTL_DEL, client_fd, NULL);
    close(client_fd);
    
    // Free slot in the clients array
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (clients[i] == client_fd) {
            clients[i] = -1;
            printf("Client disconnected. Slot %d freed.\n", i);
            break;
        }
    }
}

// Stage 3: Broadcast message to all OTHER connected clients
void broadcast_message(int sender_fd, const char *msg) {
    for (int i = 0; i < MAX_CLIENTS; i++) {
        int cfd = clients[i];
        if (cfd != -1 && cfd != sender_fd) {
            // Stage 4: Handle EPIPE / broken connections on write
            // MSG_NOSIGNAL prevents the program from crashing if the client abruptly closes
            ssize_t sent = send(cfd, msg, MSG_LENGTH, MSG_NOSIGNAL);
            if (sent < 0) {
                remove_client(cfd);
            }
        }
    }
}

int main(int argc, char *argv[]) {
    // Stage 1: The server accepts the port number as a command-line argument
    if (argc != 2) {
        fprintf(stderr, "Usage: %s <port>\n", argv[0]);
        exit(EXIT_FAILURE);
    }
    int port = atoi(argv[1]);

    // Initialize clients array
    for (int i = 0; i < MAX_CLIENTS; i++) {
        clients[i] = -1;
    }

    // Set up SIGINT handler
    struct sigaction sa;
    sa.sa_handler = handle_sigint;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;
    sigaction(SIGINT, &sa, NULL);

    // Ignore SIGPIPE to prevent crashes on broken client pipes
    signal(SIGPIPE, SIG_IGN);

    // Stage 1: Setup TCP Server
    server_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (server_fd < 0) {
        perror("Socket creation failed");
        exit(EXIT_FAILURE);
    }

    int opt = 1;
    setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    struct sockaddr_in server_addr = {0};
    server_addr.sin_family = AF_INET;
    server_addr.sin_addr.s_addr = INADDR_ANY;
    server_addr.sin_port = htons(port);

    if (bind(server_fd, (struct sockaddr *)&server_addr, sizeof(server_addr)) < 0) {
        perror("Bind failed");
        close(server_fd);
        exit(EXIT_FAILURE);
    }

    if (listen(server_fd, SOMAXCONN) < 0) {
        perror("Listen failed");
        close(server_fd);
        exit(EXIT_FAILURE);
    }

    // Stage 2: Setup epoll for multiplexing
    epoll_fd = epoll_create1(0);
    if (epoll_fd < 0) {
        perror("Epoll creation failed");
        close(server_fd);
        exit(EXIT_FAILURE);
    }

    struct epoll_event ev, events[MAX_EVENTS];
    ev.events = EPOLLIN;
    ev.data.fd = server_fd;
    epoll_ctl(epoll_fd, EPOLL_CTL_ADD, server_fd, &ev);

    printf("Server listening on port %d...\n", port);

    // Main event loop
    while (keep_running) {
        int nfds = epoll_wait(epoll_fd, events, MAX_EVENTS, -1);
        
        if (nfds < 0) {
            if (errno == EINTR) break; // Interrupted by SIGINT, exit loop cleanly
            perror("epoll_wait failed");
            break;
        }

        for (int i = 0; i < nfds; i++) {
            int current_fd = events[i].data.fd;

            // Handle New Connection
            if (current_fd == server_fd) {
                struct sockaddr_in client_addr;
                socklen_t client_len = sizeof(client_addr);
                int new_client_fd = accept(server_fd, (struct sockaddr *)&client_addr, &client_len);
                
                if (new_client_fd < 0) continue;

                // Stage 2: Check if max clients (4) reached
                int slot = -1;
                for (int j = 0; j < MAX_CLIENTS; j++) {
                    if (clients[j] == -1) {
                        slot = j;
                        break;
                    }
                }

                if (slot != -1) {
                    clients[slot] = new_client_fd;
                    ev.events = EPOLLIN;
                    ev.data.fd = new_client_fd;
                    epoll_ctl(epoll_fd, EPOLL_CTL_ADD, new_client_fd, &ev);
                    printf("New client connected in slot %d.\n", slot);
                } else {
                    // Stage 2: Reject new connection if max reached
                    printf("Max clients reached. Rejecting connection.\n");
                    close(new_client_fd);
                }
            } 
            // Handle Data from Existing Client
            else {
                char buffer[5] = {0}; // 4 bytes + null terminator
                
                // Stage 4: Read length 0 (graceful disconnect)
                ssize_t bytes_read = recv(current_fd, buffer, MSG_LENGTH, 0);

                if (bytes_read <= 0) {
                    remove_client(current_fd);
                } else {
                    // Stage 2: Print 4-byte message to terminal
                    printf("%.*s", (int)bytes_read, buffer);
                    fflush(stdout);

                    // Stage 4: Validate format precisely (e.g. p01\n or g12\n)
                    int is_valid = 1;
                    if (bytes_read != MSG_LENGTH) is_valid = 0;
                    else if (buffer[0] != 'p' && buffer[0] != 'g') is_valid = 0;
                    else if (!isdigit(buffer[1]) || !isdigit(buffer[2])) is_valid = 0;
                    else if (buffer[3] != '\n') is_valid = 0;

                    if (!is_valid) {
                        printf("Malformed message. Disconnecting client.\n");
                        remove_client(current_fd);
                        continue;
                    }

                    // Extract City ID
                    int city_id = (buffer[1] - '0') * 10 + (buffer[2] - '0');
                    
                    // Stage 4: Check if city is within [1, 20] range
                    if (city_id < 1 || city_id > MAX_CITIES) {
                        printf("City out of bounds. Disconnecting client.\n");
                        remove_client(current_fd);
                        continue;
                    }

                    // Stage 3: Update ownership and broadcast if state changed
                    int new_owner = (buffer[0] == 'p') ? 1 : 0;
                    if (cities[city_id] != new_owner) {
                        cities[city_id] = new_owner;
                        broadcast_message(current_fd, buffer);
                    }
                }
            }
        }
    }

    // Stage 3 & 4: Cleanup & Exit on SIGINT
    printf("\n\nServer shutting down. Final City Ownership:\n");
    printf("---------------------------------------------\n");
    for (int i = 1; i <= MAX_CITIES; i++) {
        printf("City %02d: %s\n", i, cities[i] == 0 ? "Greeks" : "Persians");
    }

    // Free resources
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (clients[i] != -1) {
            close(clients[i]);
        }
    }
    if (server_fd != -1) close(server_fd);
    if (epoll_fd != -1) close(epoll_fd);

    printf("Done.\n");
    return 0;
}