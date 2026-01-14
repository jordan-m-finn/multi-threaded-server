#define _GNU_SOURCE // required for pthread_tryjoin_np

#include "server.h"
#include "protocol.h"
#include <pthread.h>
#include <signal.h>
#include "MThelpers.h"
#include "linkedlist.h"
#include "debug.h"
#include <errno.h>
#include <string.h>

/**********************DECLARE ALL LOCKS HERE BETWEEN THES LINES FOR MANUAL GRADING*************/
// stats_lock: Protects clientCnt and maxDonations[] array
// Used for: Incrementing client count, updating/reading top 3 donations
// Locking strategy: Coarse-grain - single lock for all server statistics
pthread_mutex_t stats_lock;

// charity_locks[5]: Fine-grain locking - one mutex per charity index
// Used for: Updating donation counts, amounts, and top donation per charity
// Locking strategy: Fine-grain - allows concurrent updates to different charities
pthread_mutex_t charity_locks[5];

// log_lock: Protects the donation log file
// Used for: Writing log entries from any thread
// Locking strategy: Single lock to prevent interleaved log output
pthread_mutex_t log_lock;
/***********************************************************************************************/

// Global variables, statistics collected since server start-up
int clientCnt;  // # of client connections made, Updated by the main thread
uint64_t maxDonations[3];  // 3 highest total donations amounts (sum of all donations to all
                           // charities in one connection), updated by client threads
                           // index 0 is the highest total donation
charity_t charities[5]; // Global variable, one charity per index

/****************** MORE *********************/
// Log file pointer - shared across all threads
FILE* log_fp;

// SIGINT flag - volatile sig_atomic_t for signal-safe access
volatile sig_atomic_t sigint_received = 0;

// Thread ID linked list - only accessed by main thread
list_t* thread_list;

// Function prototypes
void cleanup_terminated_threads(void);
void shutdown_server(int listen_fd);
/*********************************************/

int main(int argc, char *argv[]) {

    // Arg parsing
    int opt;
    while ((opt = getopt(argc, argv, "h")) != -1) {
        switch (opt) {
            case 'h':
                fprintf(stderr, USAGE_MSG_MT);
                exit(EXIT_FAILURE);
        }
    }

    // 3 positional arguments necessary
    if (argc != 3) {
        fprintf(stderr, USAGE_MSG_MT);
        exit(EXIT_FAILURE);
    }
    unsigned int port_number = atoi(argv[1]);
    char *log_filename = argv[2];


    // INSERT SERVER INITIALIZATION CODE HERE
    // 1. Initialize server statistics and charity data
    init_server_data();
    debug("Server data initialized\n");

    // 2. Initialize the linked list for thread IDs
    thread_list = CreateList(thread_comparator, thread_printer, thread_deleter);
    if (!thread_list) {
        fatal("Failed to create thread list\n");
    }
    debug("Thread list created\n");

    // 3. Open log file (create/overwrite if exists)
    log_fp = fopen(log_filename, "w");
    if (!log_fp) {
        error("Failed to open log file: %s\n", log_filename);
        DeleteList(thread_list);
        free(thread_list);
        exit(2);
    }
    debug("Log file opened: %s\n", log_filename);

    // 4. Install SIGINT handler
    struct sigaction myaction;
    memset(&myaction, 0, sizeof(myaction));
    myaction.sa_handler = sigint_handler;
    sigemptyset(&myaction.sa_mask);
    myaction.sa_flags = 0;  // No SA_RESTART - we want accept() to be interrupted

    if (sigaction(SIGINT, &myaction, NULL) == -1) {
        error("Signal handler failed to install\n");
        fclose(log_fp);
        DeleteList(thread_list);
        free(thread_list);
        exit(EXIT_FAILURE);
    }
    debug("SIGINT handler installed\n");

    // 5. Initialize all synchronization locks
    if (init_locks() != 0) {
        error("Failed to initialize locks\n");
        fclose(log_fp);
        DeleteList(thread_list);
        free(thread_list);
        exit(EXIT_FAILURE);
    }
    debug("All locks initialized\n");
    /******************************************************************************/


    // Initiate server socket for listening
    int listen_fd = socket_listen_init(port_number);
    printf("Currently listening on port: %d.\n", port_number);
    int client_fd;
    struct sockaddr_in client_addr;
    unsigned int client_addr_len = sizeof(client_addr);

    while(1) {
        // Wait and Accept the connection from client
        client_fd = accept(listen_fd, (SA*)&client_addr, &client_addr_len);
        if (client_fd < 0) {
	    //
	    if (errno == EINTR) {
		    if (sigint_received) {
			    info("SIGINT received, initiating shutdown\n");
			    shutdown_server(listen_fd);
			    break;
		    }
	    }
	    error("Server accept failed: %s\n", strerror(errno));
	    continue;
        }

        // INSERT SERVER ACTIONS FOR CONNECTED CLIENT CODE HERE
	debug("New connection accepted: fd=%d\n", client_fd);
        
        // Clean up any terminated threads before spawning new one
        cleanup_terminated_threads();
        
        // Allocate client info structure (heap-allocated to avoid race conditions)
        client_info_t* client_info = malloc(sizeof(client_info_t));
        if (!client_info) {
            error("Failed to allocate client info\n");
            close(client_fd);
            continue;
        }
        client_info->client_fd = client_fd;
        
        // Create client thread
        pthread_t tid;
        int rc = pthread_create(&tid, NULL, client_thread_func, client_info);
        if (rc != 0) {
            error("Failed to create client thread: %s\n", strerror(rc));
            free(client_info);
            close(client_fd);
            continue;
        }
        
        // Store thread ID and add to linked list
        client_info->thread_id = tid;
        InsertAtTail(thread_list, client_info);
        
        // Increment client count
        pthread_mutex_lock(&stats_lock);
        clientCnt++;
        pthread_mutex_unlock(&stats_lock);
        
        debug("Client thread created: tid=%lu, clientCnt=%d\n", 
              (unsigned long)tid, clientCnt);
        
        // Check for SIGINT after spawning thread
        if (sigint_received) {
            info("SIGINT received after thread creation, initiating shutdown\n");
            shutdown_server(listen_fd);
            break;
        }

    }

    // ==================== CLEANUP ====================
    
    destroy_locks();
    fclose(log_fp);
    DeleteList(thread_list);
    free(thread_list);
    
    debug("Server shutdown complete\n");
    return 0;
}

/**
 * Clean up terminated threads using pthread_tryjoin_np
 */
void cleanup_terminated_threads(void) {
    if (!thread_list || thread_list->length == 0) {
        return;
    }

    node_t* current = thread_list->head;
    int index = 0;

    while (current != NULL) {
        client_info_t* info = (client_info_t*)current->data;

        int rc = pthread_tryjoin_np(info->thread_id, NULL);

        if (rc == 0) {
            debug("Cleaned up terminated thread: tid=%lu\n",
                  (unsigned long)info->thread_id);

            node_t* next = current->next;
            void* removed = RemoveByIndex(thread_list, index);
            if (removed) {
                thread_deleter(removed);
            }
            current = next;
        } else {
            current = current->next;
            index++;
        }
    }
}

/**
 * Graceful server shutdown on SIGINT
 */
void shutdown_server(int listen_fd) {
    info("Shutting down server...\n");

    // 1. Close listening socket
    close(listen_fd);
    debug("Listening socket closed\n");

    // 2. Send SIGINT to all client threads
    node_t* current = thread_list->head;
    while (current != NULL) {
        client_info_t* info = (client_info_t*)current->data;

        debug("Sending SIGINT to thread tid=%lu\n", (unsigned long)info->thread_id);
        pthread_kill(info->thread_id, SIGINT);

        current = current->next;
    }

    // 3. Join all threads
    current = thread_list->head;
    while (current != NULL) {
        client_info_t* info = (client_info_t*)current->data;

        debug("Joining thread tid=%lu\n", (unsigned long)info->thread_id);
        int rc = pthread_join(info->thread_id, NULL);
        if (rc != 0) {
            warning("Failed to join thread tid=%lu: %s\n",
                    (unsigned long)info->thread_id, strerror(rc));
        }

        current = current->next;
    }
    debug("All threads joined\n");

    // 4. Output final charity state to stdout
    print_charity_state();

    // 5. Output server statistics to stderr
    print_server_stats();
}

int socket_listen_init(int server_port){
    int sockfd;
    struct sockaddr_in servaddr;

    // socket create and verification
    sockfd = socket(AF_INET, SOCK_STREAM, 0);
    if (sockfd == -1) {
        printf("socket creation failed...\n");
        exit(EXIT_FAILURE);
    }
    else
        printf("Socket successfully created\n");
    
    memset(&servaddr, 0, sizeof(servaddr));

    servaddr.sin_family = AF_INET;
    servaddr.sin_addr.s_addr = htonl(INADDR_ANY);
    servaddr.sin_port = htons(server_port);

    int opt = 1;
    if (setsockopt(sockfd, SOL_SOCKET, SO_REUSEADDR, (char *)&opt, sizeof(opt)) < 0) {
        perror("setsockopt");
        exit(EXIT_FAILURE);
    }

    if ((bind(sockfd, (SA*)&servaddr, sizeof(servaddr))) != 0) {
        printf("socket bind failed\n");
        exit(EXIT_FAILURE);
    }
    printf("Socket successfully binded\n");

    if ((listen(sockfd, 10)) != 0) {
        printf("Listen failed\n");
        exit(EXIT_FAILURE);
    }
    
    return sockfd;
}
