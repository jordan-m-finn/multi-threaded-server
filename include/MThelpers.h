#ifndef HELPERS_H
#define HELPERS_H

#define _GNU_SOURCE  // Required for pthread_tryjoin_np

#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <signal.h>
#include "protocol.h"
#include "linkedlist.h"

// ==================== DATA STRUCTURES ====================

// Structure to pass client connection info to thread (avoids race conditions)
typedef struct {
    int client_fd;           // Socket file descriptor for client communication
    pthread_t thread_id;     // Thread ID (set after pthread_create)
} client_info_t;

// ==================== EXTERN DECLARATIONS ====================

extern int clientCnt;
extern uint64_t maxDonations[3];
extern charity_t charities[5];

// ==================== SYNCHRONIZATION PRIMITIVES ====================

extern pthread_mutex_t stats_lock;        // Protects clientCnt and maxDonations
extern pthread_mutex_t charity_locks[5];  // Fine-grain locking: one mutex per charity
extern pthread_mutex_t log_lock;          // Protects donation log file
extern FILE* log_fp;                      // Log file pointer

// SIGINT flag - volatile since modified by signal handler
extern volatile sig_atomic_t sigint_received;

// ==================== LINKED LIST HELPER FUNCTIONS ====================

int thread_comparator(const void* a, const void* b);
void thread_printer(void* data, void* fp);
void thread_deleter(void* data);

// ==================== SERVER HELPER FUNCTIONS ====================

void sigint_handler(int sig);
int init_locks(void);
void destroy_locks(void);
void init_server_data(void);
void* client_thread_func(void* arg);

// ==================== PROTOCOL MESSAGE HANDLERS ====================

int handle_donate(int client_fd, message_t* msg, uint64_t* total_donation);
int handle_cinfo(int client_fd, message_t* msg);
int handle_top(int client_fd);
int handle_logout(int client_fd, uint64_t total_donation);
int send_error(int client_fd);

// ==================== UTILITY FUNCTIONS ====================

void update_max_donations(uint64_t total_donation);
void log_action(const char* format, ...);
void print_charity_state(void);
void print_server_stats(void);

#endif
