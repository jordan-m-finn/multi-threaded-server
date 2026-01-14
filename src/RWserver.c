#define _GNU_SOURCE

#include "server.h"
#include "protocol.h"
#include "RWhelpers.h"    
#include "linkedlist.h"
#include "debug.h"    
#include <pthread.h>
#include <signal.h>
#include <errno.h>      
#include <string.h>

/**********************DECLARE ALL LOCKS HERE BETWEEN THES LINES FOR MANUAL GRADING*************/
// clientCnt_lock: Mutex protecting clientCnt variable
// Used by: Main thread (reader connections), Writer thread (writer connections)
// Locking strategy: Mutex for simple counter protection
pthread_mutex_t clientCnt_lock;

// maxDonations_rwlock: Readers-Writer lock for maxDonations[3] array
// Readers: Reader threads querying TOP command
// Writers: Writer thread updating after client LOGOUT
// Locking strategy: Coarse-grain RW lock (entire array)
pthread_rwlock_t maxDonations_rwlock;

// charities_rwlock: Readers-Writer lock for charities[5] array  
// Readers: Reader threads querying CINFO, STATS commands
// Writers: Writer thread processing DONATE command
// Locking strategy: Coarse-grain RW lock (entire array, not per-index)
pthread_rwlock_t charities_rwlock;

// log_lock: Mutex protecting donation log file
// Used by: All threads (readers and writer)
// Locking strategy: Single mutex to prevent interleaved log entries
pthread_mutex_t log_lock;

/***********************************************************************************************/

// Global variables, statistics collected since server start-up
int clientCnt;  // # of client connections made, Updated by the main thread
uint64_t maxDonations[3];  // 3 highest total donations amounts (sum of all donations to all  
                           // charities in one connection), updated by client threads
                           // index 0 is the highest total donation
charity_t charities[5]; // Global variable, one charity per index

// Log file pointer
FILE* log_fp;

// SIGINT flag
volatile sig_atomic_t sigint_received = 0;

// Writer thread ID and port
pthread_t writer_thread_id;
unsigned int writer_port;

// Reader thread list (for cleanup on SIGINT)
list_t* reader_thread_list;

// Function prototypes
void cleanup_terminated_threads(void);
void shutdown_server(int listen_fd);

int main(int argc, char *argv[]) {

    // Arg parsing
    int opt;
    while ((opt = getopt(argc, argv, "h")) != -1) {
        switch (opt) {
            case 'h':
                fprintf(stderr, USAGE_MSG_RW);
                exit(EXIT_FAILURE);
        }
    }

    // 3 positional arguments necessary
    if (argc != 4) {
        fprintf(stderr, USAGE_MSG_RW);
        exit(EXIT_FAILURE);
    }
    unsigned int r_port_number = atoi(argv[1]);
    unsigned int w_port_number = atoi(argv[2]);
    char *log_filename = argv[3];


    // INSERT SERVER INITIALIZATION CODE HERE
    // Store writer port in global for writer thread
    writer_port = w_port_number;

    // 1. Initialize server statistics and charity data
    init_server_data();
    debug("Server data initialized\n");

    // 2. Initialize the linked list for reader thread IDs
    reader_thread_list = CreateList(thread_comparator, thread_printer, thread_deleter);
    if (!reader_thread_list) {
        fatal("Failed to create reader thread list\n");
    }
    debug("Reader thread list created\n");

    // 3. Open log file
    log_fp = fopen(log_filename, "w");
    if (!log_fp) {
        error("Failed to open log file: %s\n", log_filename);
        DeleteList(reader_thread_list);
        free(reader_thread_list);
        exit(2);
    }
    debug("Log file opened: %s\n", log_filename);

    // 4. Install SIGINT handler
    struct sigaction myaction;
    memset(&myaction, 0, sizeof(myaction));
    myaction.sa_handler = sigint_handler;
    sigemptyset(&myaction.sa_mask);
    myaction.sa_flags = 0;

    if (sigaction(SIGINT, &myaction, NULL) == -1) {
        error("Signal handler failed to install\n");
        fclose(log_fp);
        DeleteList(reader_thread_list);
        free(reader_thread_list);
        exit(EXIT_FAILURE);
    }
    debug("SIGINT handler installed\n");

    // 5. Initialize all synchronization locks
    if (init_rw_locks() != 0) {
        error("Failed to initialize RW locks\n");
        fclose(log_fp);
        DeleteList(reader_thread_list);
        free(reader_thread_list);
        exit(EXIT_FAILURE);
    }
    debug("All RW locks initialized\n");

    // CREATE WRITER THREAD HERE
    int rc = pthread_create(&writer_thread_id, NULL, writer_thread_func, NULL);
    if (rc != 0) {
        error("Failed to create writer thread: %s\n", strerror(rc));
        destroy_rw_locks();
        fclose(log_fp);
        DeleteList(reader_thread_list);
        free(reader_thread_list);
        exit(EXIT_FAILURE);
    }
    debug("Writer thread created: tid=%lu\n", (unsigned long)writer_thread_id);

    // Initiate server socket for listening for reader clients
    int reader_listen_fd = socket_listen_init(r_port_number); 
    printf("Listening for readers on port %d.\n", r_port_number);

    int reader_fd;
    struct sockaddr_in client_addr;
    unsigned int client_addr_len = sizeof(client_addr);

    while(1) {
        // Wait and Accept the connection from client
        reader_fd = accept(reader_listen_fd, (SA*)&client_addr, &client_addr_len);
        if (reader_fd < 0) {
		if (errno == EINTR) {
			if (sigint_received) {
				info("SIGINT received, initiating shutdown\n");
				shutdown_server(reader_listen_fd);
				break;
			}
			continue;
		}
		error("Reader accept failed: %s\n", strerror(errno));
		continue;
        }
        
        // INSERT SERVER ACTIONS FOR CONNECTED READER CLIENT CODE HERE
	debug("Reader connection accepted: fd=%d\n", reader_fd);
        
        // Clean up terminated reader threads
        cleanup_terminated_threads();
        
        // Allocate client info
        client_info_t* client_info = malloc(sizeof(client_info_t));
        if (!client_info) {
            error("Failed to allocate client info\n");
            close(reader_fd);
            continue;
        }
        client_info->client_fd = reader_fd;
        
        // Create reader thread
        pthread_t tid;
        rc = pthread_create(&tid, NULL, reader_thread_func, client_info);
        if (rc != 0) {
            error("Failed to create reader thread: %s\n", strerror(rc));
            free(client_info);
            close(reader_fd);
            continue;
        }
        
        // Store thread ID and add to list
        client_info->thread_id = tid;
        InsertAtTail(reader_thread_list, client_info);
        
        // Increment client count (readers counted by main thread)
        pthread_mutex_lock(&clientCnt_lock);
        clientCnt++;
        pthread_mutex_unlock(&clientCnt_lock);
        
        debug("Reader thread created: tid=%lu, clientCnt=%d\n", 
              (unsigned long)tid, clientCnt);
        
        // Check for SIGINT after spawning
        if (sigint_received) {
            info("SIGINT received after thread creation\n");
            shutdown_server(reader_listen_fd);
            break;
        }
    }

    // ==================== CLEANUP ====================
    
    destroy_rw_locks();
    fclose(log_fp);
    DeleteList(reader_thread_list);
    free(reader_thread_list);
    
    debug("RW Server shutdown complete\n");
    return 0;
}

/**
 * Clean up terminated reader threads using pthread_tryjoin_np
 */
void cleanup_terminated_threads(void) {
    if (!reader_thread_list || reader_thread_list->length == 0) {
        return;
    }

    node_t* current = reader_thread_list->head;
    int index = 0;

    while (current != NULL) {
        client_info_t* info = (client_info_t*)current->data;

        int rc = pthread_tryjoin_np(info->thread_id, NULL);

        if (rc == 0) {
            debug("Cleaned up terminated reader thread: tid=%lu\n",
                  (unsigned long)info->thread_id);

            node_t* next = current->next;
            void* removed = RemoveByIndex(reader_thread_list, index);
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
    info("Shutting down RW server...\n");

    // 1. Close reader listening socket
    close(listen_fd);
    debug("Reader listening socket closed\n");

    // 2. Send SIGINT to writer thread
    debug("Sending SIGINT to writer thread tid=%lu\n", (unsigned long)writer_thread_id);
    pthread_kill(writer_thread_id, SIGINT);

    // 3. Send SIGINT to all reader threads
    node_t* current = reader_thread_list->head;
    while (current != NULL) {
        client_info_t* info = (client_info_t*)current->data;
        debug("Sending SIGINT to reader thread tid=%lu\n", (unsigned long)info->thread_id);
        pthread_kill(info->thread_id, SIGINT);
        current = current->next;
    }

    // 4. Join writer thread
    debug("Joining writer thread\n");
    int rc = pthread_join(writer_thread_id, NULL);
    if (rc != 0) {
        warning("Failed to join writer thread: %s\n", strerror(rc));
    }

    // 5. Join all reader threads
    current = reader_thread_list->head;
    while (current != NULL) {
        client_info_t* info = (client_info_t*)current->data;
        debug("Joining reader thread tid=%lu\n", (unsigned long)info->thread_id);
        rc = pthread_join(info->thread_id, NULL);
        if (rc != 0) {
            warning("Failed to join reader thread: %s\n", strerror(rc));
        }
        current = current->next;
    }
    debug("All threads joined\n");

    // 6. Output final charity state to stdout
    print_charity_state_rw();

    // 7. Output server statistics to stderr
    print_server_stats_rw();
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

    bzero(&servaddr, sizeof(servaddr));

    // assign IP, PORT
    servaddr.sin_family = AF_INET;
    servaddr.sin_addr.s_addr = htonl(INADDR_ANY);
    servaddr.sin_port = htons(server_port);

    int opt = 1;
    
    if(setsockopt(sockfd, SOL_SOCKET, SO_REUSEPORT, (char *)&opt, sizeof(opt))<0)
    {
    	perror("setsockopt");exit(EXIT_FAILURE); 
    }

    // Binding newly created socket to given IP and verification
    if ((bind(sockfd, (SA*)&servaddr, sizeof(servaddr))) != 0) {
        printf("socket bind failed\n");
        exit(EXIT_FAILURE);
    }
    else
        printf("Socket successfully binded\n");

    // Now server is ready to listen and verification
    if ((listen(sockfd, 1)) != 0) {
        printf("Listen failed\n");
        exit(EXIT_FAILURE);
    }
    return sockfd;
}


