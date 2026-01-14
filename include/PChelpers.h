#ifndef HELPERS_H
#define HELPERS_H

// INSERT FUNCTION DECLARATIONS HERE
#define _GNU_SOURCE

#include <pthread.h>
#include <semaphore.h>
#include <stdint.h>
#include <stdio.h>
#include <signal.h>
#include "protocol.h"
#include "linkedlist.h"

// ==================== CONSTANTS ====================

#define BUFFER_SIZE 5  // Size of the job buffer (matches job_t buffer[5] in protocol.h)

// ==================== DATA STRUCTURES ====================

// Structure to pass client connection info to thread
typedef struct {
    int client_fd;
    pthread_t thread_id;
} client_info_t;

// Structure to pass job thread info
typedef struct {
    int job_id;              // Job thread index (0 to N-1)
    pthread_t thread_id;     // Thread ID
} job_info_t;

// ==================== EXTERN DECLARATIONS ====================

extern int clientCnt;
extern uint64_t maxDonations[3];
extern charity_t charities[5];

// ==================== JOB BUFFER ====================

// Circular buffer for producer-consumer
extern job_t job_buffer[BUFFER_SIZE];
extern int buffer_in;   // Producer inserts at this index
extern int buffer_out;  // Consumer removes from this index

// ==================== SYNCHRONIZATION PRIMITIVES ====================

// Producer-Consumer synchronization for job buffer
extern sem_t buffer_empty;           // Counts empty slots (init to BUFFER_SIZE)
extern sem_t buffer_full;            // Counts filled slots (init to 0)
extern pthread_mutex_t buffer_lock;  // Protects buffer access

// Coarse-grain RW lock for maxDonations (job threads read/write)
extern pthread_rwlock_t maxDonations_rwlock;

// Fine-grain mutex for charities (one per charity index)
extern pthread_mutex_t charity_locks[5];

// Mutex for log file (all threads write)
extern pthread_mutex_t log_lock;

// Log file pointer
extern FILE* log_fp;

// SIGINT flag
extern volatile sig_atomic_t sigint_received;

// Number of job threads
extern int num_job_threads;

// ==================== LINKED LIST HELPER FUNCTIONS ====================

int client_thread_comparator(const void* a, const void* b);
void client_thread_printer(void* data, void* fp);
void client_thread_deleter(void* data);

int job_thread_comparator(const void* a, const void* b);
void job_thread_printer(void* data, void* fp);
void job_thread_deleter(void* data);

// ==================== SERVER HELPER FUNCTIONS ====================

void sigint_handler(int sig);
int init_pc_locks(void);
void destroy_pc_locks(void);
void init_server_data(void);

// ==================== THREAD FUNCTIONS ====================

// Client thread (producer): receives messages and puts them in buffer
void* client_thread_func(void* arg);

// Job thread (consumer): removes jobs from buffer and processes them
void* job_thread_func(void* arg);

// ==================== BUFFER OPERATIONS ====================

void buffer_insert(job_t* job);
void buffer_remove(job_t* job);

// ==================== PROTOCOL MESSAGE HANDLERS (JOB THREAD) ====================

int handle_donate_job(int job_id, int client_fd, message_t* msg);
int handle_cinfo_job(int job_id, int client_fd, message_t* msg);
int handle_top_job(int job_id, int client_fd);
int send_error_job(int job_id, int client_fd);

// ==================== UTILITY FUNCTIONS ====================

void update_max_donations_pc(uint64_t donation_amount);
void log_action_pc(const char* format, ...);
void print_charity_state_pc(void);
void print_server_stats_pc(void);

#endif
