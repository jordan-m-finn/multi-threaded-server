#ifndef HELPERS_H
#define HELPERS_H

// INSERT FUNCTION DECLARATIONS HERE
#define _GNU_SOURCE

#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <signal.h>
#include "protocol.h"
#include "linkedlist.h"

// ==================== DATA STRUCTURES ====================

// Structure to pass client connection info to thread
typedef struct {
    int client_fd;
    pthread_t thread_id;
} client_info_t;

// ==================== EXTERN DECLARATIONS ====================

extern int clientCnt;
extern uint64_t maxDonations[3];
extern charity_t charities[5];

// ==================== SYNCHRONIZATION PRIMITIVES ====================

// Mutex for clientCnt (modified by main thread and writer thread)
extern pthread_mutex_t clientCnt_lock;

// Readers-Writer lock for maxDonations array (coarse-grain)
// - Readers: reader threads querying TOP
// - Writers: writer thread updating after LOGOUT
extern pthread_rwlock_t maxDonations_rwlock;

// Readers-Writer lock for charities array (coarse-grain)
// - Readers: reader threads querying CINFO, STATS
// - Writers: writer thread processing DONATE
extern pthread_rwlock_t charities_rwlock;

// Mutex for log file (all threads write)
extern pthread_mutex_t log_lock;

// Log file pointer
extern FILE* log_fp;

// SIGINT flag
extern volatile sig_atomic_t sigint_received;

// Writer thread ID (for main thread to join on shutdown)
extern pthread_t writer_thread_id;

// Writer listening port (passed to writer thread)
extern unsigned int writer_port;

// ==================== LINKED LIST HELPER FUNCTIONS ====================

int thread_comparator(const void* a, const void* b);
void thread_printer(void* data, void* fp);
void thread_deleter(void* data);

// ==================== SERVER HELPER FUNCTIONS ====================

void sigint_handler(int sig);
int init_rw_locks(void);
void destroy_rw_locks(void);
void init_server_data(void);

// ==================== THREAD FUNCTIONS ====================

// Writer thread: handles donor connections one at a time
void* writer_thread_func(void* arg);

// Reader thread: handles observer client
void* reader_thread_func(void* arg);

// ==================== PROTOCOL MESSAGE HANDLERS (WRITER) ====================

int handle_donate_writer(int client_fd, message_t* msg, uint64_t* total_donation);
int handle_logout_writer(int client_fd, uint64_t total_donation);
int send_error_rw(int client_fd);

// ==================== PROTOCOL MESSAGE HANDLERS (READER) ====================

int handle_cinfo_reader(int client_fd, message_t* msg);
int handle_top_reader(int client_fd);
int handle_stats_reader(int client_fd);
int handle_logout_reader(int client_fd);

// ==================== UTILITY FUNCTIONS ====================

void update_max_donations_rw(uint64_t total_donation);
void log_action_rw(const char* format, ...);
void print_charity_state_rw(void);
void print_server_stats_rw(void);

#endif
