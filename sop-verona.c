#include "l7-common.h"

void usage(char *name)
{
    printf("%s <timeout>\n", name);
    printf("  timeout - max waiting time after receiving the last message/connection (in seconds)\n");
    exit(EXIT_FAILURE);
}

#define SWAP(a, b)                      \
    do                                  \
    {                                   \
        __typeof__(a) __a = (a);        \
        __typeof__(b) __b = (b);        \
        __typeof__(*__a) __tmp = *__a;  \
        *__a = *__b;                    \
        *__b = __tmp;                   \
    } while (0)

#define MAX_CLIENTS 10
#define MAX_PAIRS 3
#define UNIX_SK_NAME "Laurenty"
#define MAX_MSG_LEN 63

volatile sig_atomic_t do_work = 1;

// --- STAGE 2: Client State Management ---
typedef struct {
    int fd;
    char name[MAX_MSG_LEN + 1];
    char beloved[MAX_MSG_LEN + 1];
    char buf[MAX_MSG_LEN + 1]; // Buffer for incomplete messages
    int buf_len;
} ClientState;

ClientState clients[MAX_CLIENTS];

// Initialize the array of clients
void init_clients() {
    for (int i = 0; i < MAX_CLIENTS; i++) {
        clients[i].fd = -1;
        clients[i].name[0] = '\0';
        clients[i].beloved[0] = '\0';
        clients[i].buf[0] = '\0';
        clients[i].buf_len = 0;
    }
}

// Safely remove a client, close their descriptor, and reset their slot
void remove_client(int epoll_fd, int index) {
    if (clients[index].fd != -1) {
        epoll_ctl(epoll_fd, EPOLL_CTL_DEL, clients[index].fd, NULL);
        close(clients[index].fd);
        
        // Reset the slot
        clients[index].fd = -1;
        clients[index].name[0] = '\0';
        clients[index].beloved[0] = '\0';
        clients[index].buf[0] = '\0';
        clients[index].buf_len = 0;
    }
}
// -----------------------------------------

int main(int argc, char **argv)
{
    if (argc != 2)
    {
        usage(argv[0]);
        exit(EXIT_FAILURE);
    }

    int timeout = atoi(argv[1]);
    if (timeout < 1)
    {
        usage(argv[0]);
        exit(EXIT_FAILURE);
    }

    int local_listen_socket;
    sethandler(SIG_IGN, SIGPIPE);

    // Initialize our client state array
    init_clients();

    local_listen_socket = bind_local_socket(UNIX_SK_NAME, SOMAXCONN);
    int epoll_fd = epoll_create1(0);
    if (epoll_fd == -1) {
        perror("Failed to create epoll file descriptor");
        return EXIT_FAILURE;
    }

    struct epoll_event ev, events[MAX_CLIENTS + 1];
    ev.events = EPOLLIN;
    ev.data.fd = local_listen_socket;

    if (epoll_ctl(epoll_fd, EPOLL_CTL_ADD, local_listen_socket, &ev) == -1) {
        perror("epoll_ctl failed for local_listen_socket");
        close(epoll_fd);
        close(local_listen_socket);
        unlink(UNIX_SK_NAME);
        return EXIT_FAILURE;
    }
    
    while (do_work) {
        // Wait for an event or for the timeout to expire
        int nfds = epoll_wait(epoll_fd, events, MAX_CLIENTS + 1, timeout * 1000);
        
        if (nfds == -1) {
            // If interrupted by a signal, resume waiting
            if (errno == EINTR) continue;
            perror("epoll_wait failed");
            break;
        }

        // If epoll_wait returns 0, the timeout has expired with no new connections
        if (nfds == 0) {
            printf("No one needs my help anymore!\n");
            break;
        }

        // Process the returned events
        for (int i = 0; i < nfds; ++i) {
            int current_fd = events[i].data.fd;

            // --- 1. NEW INCOMING CONNECTION ---
            if (current_fd == local_listen_socket) {
                int client_fd = add_new_client(local_listen_socket);
                if (client_fd < 0) continue;

                // Find an empty slot in our clients array
                int slot = -1;
                for (int j = 0; j < MAX_CLIENTS; j++) {
                    if (clients[j].fd == -1) {
                        slot = j;
                        break;
                    }
                }

                if (slot != -1) {
                    clients[slot].fd = client_fd;
                    
                    struct epoll_event client_ev;
                    client_ev.events = EPOLLIN;
                    client_ev.data.fd = client_fd;
                    epoll_ctl(epoll_fd, EPOLL_CTL_ADD, client_fd, &client_ev);
                    
                    // Stage 1 requirement
                    printf("Another young person (%d) needs my help!\n", client_fd);
                } else {
                    // Maximum clients reached
                    close(client_fd);
                }
            } 
            // --- 2. DATA FROM AN EXISTING CLIENT ---
            else {
                // Find which client array index matches this fd
                int cidx = -1;
                for (int j = 0; j < MAX_CLIENTS; j++) {
                    if (clients[j].fd == current_fd) {
                        cidx = j;
                        break;
                    }
                }

                if (cidx != -1) {
                    char temp_buf[MAX_MSG_LEN + 1];
                    ssize_t bytes_read = read(current_fd, temp_buf, MAX_MSG_LEN);

                    if (bytes_read <= 0) {
                        // Stage 2: Client disconnected prematurely
                        if (strlen(clients[cidx].name) == 0) {
                            printf("I lost contact with ??\n");
                        } else {
                            printf("I lost contact with %s\n", clients[cidx].name);
                        }
                        remove_client(epoll_fd, cidx);
                    } else {
                        // Process the incoming bytes character by character
                        for (ssize_t k = 0; k < bytes_read; k++) {
                            if (temp_buf[k] == '\n') {
                                // We reached the end of a complete message!
                                clients[cidx].buf[clients[cidx].buf_len] = '\0'; 
                                
                                if (strlen(clients[cidx].name) == 0) {
                                    // It's the first message: store the name
                                    strncpy(clients[cidx].name, clients[cidx].buf, MAX_MSG_LEN);
                                } else {
                                    // It's the second message: store the beloved's name
                                    strncpy(clients[cidx].beloved, clients[cidx].buf, MAX_MSG_LEN);
                                    
                                    // Stage 2: Print success and close connection
                                    printf("%s wants to marry %s\n", clients[cidx].name, clients[cidx].beloved);
                                    
                                    remove_client(epoll_fd, cidx);
                                    break; // Stop parsing buffer, connection is closed
                                }
                                
                                // Reset the buffer length for the next message
                                clients[cidx].buf_len = 0; 
                            } else {
                                // Keep buffering incoming characters
                                if (clients[cidx].buf_len < MAX_MSG_LEN) {
                                    clients[cidx].buf[clients[cidx].buf_len++] = temp_buf[k];
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    // Cleanup: Release resources and remove traces from the file system
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (clients[i].fd != -1) {
            close(clients[i].fd);
        }
    }
    close(epoll_fd);
    close(local_listen_socket);
    unlink(UNIX_SK_NAME);

    return EXIT_SUCCESS;
}