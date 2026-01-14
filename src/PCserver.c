#define _GNU_SOURCE

#include "server.h"
#include "protocol.h"
#include <pthread.h>
#include <signal.h>
#include "PChelpers.h"
#include "linkedlist.h"
#include "debug.h"
#include <semaphore.h>
#include <errno.h>
#include <string.h>

/**********************DECLARE ALL LOCKS HERE BETWEEN THES LINES FOR MANUAL GRADING*************/
// buffer_empty: Semaphore counting empty buffer slots
// Used by: Client threads (producers) wait, Job threads (consumers) post
// Locking strategy: Part of producer-consumer pattern, init to BUFFER_SIZE
sem_t buffer_empty;

// buffer_full: Semaphore counting filled buffer slots
// Used by: Job threads (consumers) wait, Client threads (producers) post
// Locking strategy: Part of producer-consumer pattern, init to 0
sem_t buffer_full;

// buffer_lock: Mutex protecting buffer array access
// Used by: Both client and job threads when inserting/removing from buffer
// Locking strategy: Held briefly during buffer operations
pthread_mutex_t buffer_lock;

// maxDonations_rwlock: Readers-Writer lock for maxDonations[3] array
// Readers: Job threads reading for TOP command
// Writers: Job threads updating after DONATE
// Locking strategy: Coarse-grain RW lock (entire array)
pthread_rwlock_t maxDonations_rwlock;

// charity_locks[5]: Fine-grain locking - one mutex per charity index
// Used by: Job threads updating/reading charity data
// Locking strategy: Fine-grain - allows concurrent access to different charities
pthread_mutex_t charity_locks[5];

// log_lock: Mutex protecting donation log file
// Used by: All threads (main, client, job)
// Locking strategy: Single mutex to prevent interleaved log entries
pthread_mutex_t log_lock;

/***********************************************************************************************/

// Global variables, statistics collected since server start-up
int clientCnt;  // # of client connections made, Updated by the main thread
uint64_t maxDonations[3];  // 3 highest total donations amounts (sum of all donations to all  
                           // charities in one connection), updated by client threads
                           // index 0 is the highest total donation
charity_t charities[5];    // Global variable, one charity per index

// Global variable for job buffer (connection between client and job threads)
job_t job_buffer[BUFFER_SIZE];
int buffer_in = 0;
int buffer_out = 0;

// Log file pointer
FILE* log_fp;

// SIGINT flag
volatile sig_atomic_t sigint_received = 0;

// Number of job threads
int num_job_threads;

// Thread lists
list_t* client_thread_list;  // List of client (producer) threads
list_t* job_thread_list;     // List of job (consumer) threads

// Function prototypes
void cleanup_terminated_threads(void);
void shutdown_server(int listen_fd);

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

    // 4 positional arguments necessary
    if (argc != 4) {
        fprintf(stderr, USAGE_MSG_MT);
        exit(EXIT_FAILURE);
    }
    unsigned int port_number = atoi(argv[1]);
    num_job_threads = atoi(argv[2]);
    char *log_filename = argv[3];

    if (num_job_threads <= 0) {
	   error("Number of job threads must be positive\n");
	   exit(EXIT_FAILURE);
    } 
    
    // INSERT SERVER INITIALIZATION CODE HERE
    // 1. Initialize server statistics and charity data
    init_server_data();
    debug("Server data initialized\n");
    
    // 2. Initialize linked lists for thread management
    client_thread_list = CreateList(client_thread_comparator, client_thread_printer, client_thread_deleter);
    if (!client_thread_list) {
        fatal("Failed to create client thread list\n");
    }
    
    job_thread_list = CreateList(job_thread_comparator, job_thread_printer, job_thread_deleter);
    if (!job_thread_list) {
        DeleteList(client_thread_list);
        free(client_thread_list);
        fatal("Failed to create job thread list\n");
    }
    debug("Thread lists created\n");
    
    // 3. Open log file
    log_fp = fopen(log_filename, "w");
    if (!log_fp) {
        error("Failed to open log file: %s\n", log_filename);
        DeleteList(client_thread_list);
        free(client_thread_list);
        DeleteList(job_thread_list);
        free(job_thread_list);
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
        DeleteList(client_thread_list);
        free(client_thread_list);
        DeleteList(job_thread_list);
        free(job_thread_list);
        exit(EXIT_FAILURE);
    }
    debug("SIGINT handler installed\n");
    
    // 5. Initialize all synchronization locks
    if (init_pc_locks() != 0) {
        error("Failed to initialize PC locks\n");
        fclose(log_fp);
        DeleteList(client_thread_list);
        free(client_thread_list);
        DeleteList(job_thread_list);
        free(job_thread_list);
        exit(EXIT_FAILURE);
    }
    debug("All PC locks initialized\n");

    // ==================== CREATE JOB THREADS (CONSUMERS) ====================
    
    debug("Creating %d job threads\n", num_job_threads);
    
    for (int i = 0; i < num_job_threads; i++) {
        job_info_t* job_info = malloc(sizeof(job_info_t));
        if (!job_info) {
            error("Failed to allocate job_info\n");
            continue;
        }
        job_info->job_id = i;
        
        pthread_t tid;
        int rc = pthread_create(&tid, NULL, job_thread_func, job_info);
        if (rc != 0) {
            error("Failed to create job thread %d: %s\n", i, strerror(rc));
            free(job_info);
            continue;
        }
        
        job_info->thread_id = tid;
        InsertAtTail(job_thread_list, job_info);
        
        debug("Job thread %d created: tid=%lu\n", i, (unsigned long)tid);
    }
    
    info("Created %d job threads\n", job_thread_list->length);

    // Initiate server socket for listening
    int listen_fd = socket_listen_init(port_number);
    printf("Currently listening on port: %d.\n", port_number);
    
    struct sockaddr_in client_addr;
    unsigned int client_addr_len = sizeof(client_addr);

    while(1) {
        // Wait and Accept the connection from client
        int client_fd = accept(listen_fd, (SA*)&client_addr, &client_addr_len);
        if (client_fd < 0) {
       		if (errno == EINTR) {
		       if (sigint_received) {
				info("SIGINT received, initiating shutdown\n");
                    		shutdown_server(listen_fd);
                    		break;
		       }
       		       continue;
		}
		error("Server accept failed: %s\n", strerror(errno));
            	continue;		
	}

        // INSERT SERVER ACTIONS FOR CONNECTED CLIENT CODE HERE
	debug("New connection accepted: fd=%d\n", client_fd);
        
        // Clean up terminated client threads
        cleanup_terminated_threads();
        
        // Allocate client info
        client_info_t* client_info = malloc(sizeof(client_info_t));
        if (!client_info) {
            error("Failed to allocate client info\n");
            close(client_fd);
            continue;
        }
        client_info->client_fd = client_fd;
        
        // Create client thread (producer)
        pthread_t tid;
        int rc = pthread_create(&tid, NULL, client_thread_func, client_info);
        if (rc != 0) {
            error("Failed to create client thread: %s\n", strerror(rc));
            free(client_info);
            close(client_fd);
            continue;
        }
        
        // Store thread ID and add to list
        client_info->thread_id = tid;
        InsertAtTail(client_thread_list, client_info);
        
        // Increment client count (main thread only)
        clientCnt++;
        
        debug("Client thread created: tid=%lu, clientCnt=%d\n", 
              (unsigned long)tid, clientCnt);
        
        // Check for SIGINT after spawning
        if (sigint_received) {
            info("SIGINT received after thread creation\n");
            shutdown_server(listen_fd);
            break;
        }
    }

    // ==================== CLEANUP ====================
    
    destroy_pc_locks();
    fclose(log_fp);
    DeleteList(client_thread_list);
    free(client_thread_list);
    DeleteList(job_thread_list);
    free(job_thread_list);
    
    debug("PC Server shutdown complete\n");
    return 0;	

}

/**
 * Clean up terminated client threads using pthread_tryjoin_np
 */
void cleanup_terminated_threads(void) {
    if (!client_thread_list || client_thread_list->length == 0) {
        return;
    }

    node_t* current = client_thread_list->head;
    int index = 0;

    while (current != NULL) {
        client_info_t* info = (client_info_t*)current->data;

        int rc = pthread_tryjoin_np(info->thread_id, NULL);

        if (rc == 0) {
            debug("Cleaned up terminated client thread: tid=%lu\n",
                  (unsigned long)info->thread_id);

            node_t* next = current->next;
            void* removed = RemoveByIndex(client_thread_list, index);
            if (removed) {
                client_thread_deleter(removed);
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
    info("Shutting down PC server...\n");

    // 1. Close listening socket
    close(listen_fd);
    debug("Listening socket closed\n");

    // 2. Send SIGINT to all client threads (producers)
    node_t* current = client_thread_list->head;
    while (current != NULL) {
        client_info_t* info = (client_info_t*)current->data;
        debug("Sending SIGINT to client thread tid=%lu\n", (unsigned long)info->thread_id);
        pthread_kill(info->thread_id, SIGINT);
        current = current->next;
    }

    // 3. Send SIGINT to all job threads (consumers)
    // Also post to buffer_full to unblock any waiting job threads
    current = job_thread_list->head;
    while (current != NULL) {
        job_info_t* info = (job_info_t*)current->data;
        debug("Sending SIGINT to job thread %d, tid=%lu\n",
              info->job_id, (unsigned long)info->thread_id);
        pthread_kill(info->thread_id, SIGINT);
        current = current->next;
    }

    // 4. Join all client threads
    current = client_thread_list->head;
    while (current != NULL) {
        client_info_t* info = (client_info_t*)current->data;
        debug("Joining client thread tid=%lu\n", (unsigned long)info->thread_id);
        int rc = pthread_join(info->thread_id, NULL);
        if (rc != 0) {
            warning("Failed to join client thread: %s\n", strerror(rc));
        }
        current = current->next;
    }
    debug("All client threads joined\n");

    // 5. Join all job threads
    current = job_thread_list->head;
    while (current != NULL) {
        job_info_t* info = (job_info_t*)current->data;
        debug("Joining job thread %d, tid=%lu\n",
              info->job_id, (unsigned long)info->thread_id);
        int rc = pthread_join(info->thread_id, NULL);
        if (rc != 0) {
            warning("Failed to join job thread %d: %s\n", info->job_id, strerror(rc));
        }
        current = current->next;
    }
    debug("All job threads joined\n");

    // 6. Output final charity state to stdout
    print_charity_state_pc();

    // 7. Output server statistics to stderr
    print_server_stats_pc();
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

    // assign IP, PORT
    servaddr.sin_family = AF_INET;
    servaddr.sin_addr.s_addr = htonl(INADDR_ANY);
    servaddr.sin_port = htons(server_port);

    int opt = 1;

    if(setsockopt(sockfd, SOL_SOCKET, SO_REUSEPORT, (char *)&opt, sizeof(opt))<0)
    {
    	perror("setsockopt");
	exit(EXIT_FAILURE);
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


