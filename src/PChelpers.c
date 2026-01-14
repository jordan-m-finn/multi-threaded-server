#define _GNU_SOURCE

#include "server.h"
#include "protocol.h"
#include "PChelpers.h"
#include "debug.h"
#include <pthread.h>
#include <semaphore.h>
#include <signal.h>
#include <string.h>
#include <stdarg.h>
#include <errno.h>
#include <unistd.h>

// ==================== LOCK MANAGEMENT ====================

/**
 * Initialize all synchronization primitives for PC server
 *
 * Locking Strategy:
 * 1. buffer_empty (semaphore): Counts empty buffer slots, init to BUFFER_SIZE
 * 2. buffer_full (semaphore): Counts filled buffer slots, init to 0
 * 3. buffer_lock (mutex): Protects buffer array access
 * 4. maxDonations_rwlock (rwlock): Coarse-grain for maxDonations array
 * 5. charity_locks[5] (mutexes): Fine-grain, one per charity
 * 6. log_lock (mutex): Protects log file writes
 */
int init_pc_locks(void) {
    // Initialize buffer semaphores
    if (sem_init(&buffer_empty, 0, BUFFER_SIZE) != 0) {
        error("Failed to initialize buffer_empty semaphore\n");
        return -1;
    }

    if (sem_init(&buffer_full, 0, 0) != 0) {
        error("Failed to initialize buffer_full semaphore\n");
        sem_destroy(&buffer_empty);
        return -1;
    }

    // Initialize buffer mutex
    if (pthread_mutex_init(&buffer_lock, NULL) != 0) {
        error("Failed to initialize buffer_lock\n");
        sem_destroy(&buffer_empty);
        sem_destroy(&buffer_full);
        return -1;
    }

    // Initialize maxDonations rwlock
    if (pthread_rwlock_init(&maxDonations_rwlock, NULL) != 0) {
        error("Failed to initialize maxDonations_rwlock\n");
        sem_destroy(&buffer_empty);
        sem_destroy(&buffer_full);
        pthread_mutex_destroy(&buffer_lock);
        return -1;
    }

    // Initialize charity locks (fine-grain)
    for (int i = 0; i < 5; i++) {
        if (pthread_mutex_init(&charity_locks[i], NULL) != 0) {
            error("Failed to initialize charity_locks[%d]\n", i);
            sem_destroy(&buffer_empty);
            sem_destroy(&buffer_full);
            pthread_mutex_destroy(&buffer_lock);
            pthread_rwlock_destroy(&maxDonations_rwlock);
            for (int j = 0; j < i; j++) {
                pthread_mutex_destroy(&charity_locks[j]);
            }
            return -1;
        }
    }

    // Initialize log mutex
    if (pthread_mutex_init(&log_lock, NULL) != 0) {
        error("Failed to initialize log_lock\n");
        sem_destroy(&buffer_empty);
        sem_destroy(&buffer_full);
        pthread_mutex_destroy(&buffer_lock);
        pthread_rwlock_destroy(&maxDonations_rwlock);
        for (int i = 0; i < 5; i++) {
            pthread_mutex_destroy(&charity_locks[i]);
        }
        return -1;
    }

    debug("All PC locks initialized successfully\n");
    return 0;
}

void destroy_pc_locks(void) {
    sem_destroy(&buffer_empty);
    sem_destroy(&buffer_full);
    pthread_mutex_destroy(&buffer_lock);
    pthread_rwlock_destroy(&maxDonations_rwlock);
    for (int i = 0; i < 5; i++) {
        pthread_mutex_destroy(&charity_locks[i]);
    }
    pthread_mutex_destroy(&log_lock);
    debug("All PC locks destroyed\n");
}

// ==================== SIGNAL HANDLER ====================

void sigint_handler(int sig) {
    (void)sig;
    sigint_received = 1;
}

// ==================== LINKED LIST HELPER FUNCTIONS ====================

int client_thread_comparator(const void* a, const void* b) {
    client_info_t* info_a = (client_info_t*)a;
    client_info_t* info_b = (client_info_t*)b;

    if (pthread_equal(info_a->thread_id, info_b->thread_id)) {
        return 0;
    }
    return (info_a->thread_id > info_b->thread_id) ? 1 : -1;
}

void client_thread_printer(void* data, void* fp) {
    client_info_t* info = (client_info_t*)data;
    fprintf((FILE*)fp, "Client Thread ID: %lu, Client FD: %d",
            (unsigned long)info->thread_id, info->client_fd);
}

void client_thread_deleter(void* data) {
    free(data);
}

int job_thread_comparator(const void* a, const void* b) {
    job_info_t* info_a = (job_info_t*)a;
    job_info_t* info_b = (job_info_t*)b;

    if (pthread_equal(info_a->thread_id, info_b->thread_id)) {
        return 0;
    }
    return (info_a->thread_id > info_b->thread_id) ? 1 : -1;
}

void job_thread_printer(void* data, void* fp) {
    job_info_t* info = (job_info_t*)data;
    fprintf((FILE*)fp, "Job Thread ID: %lu, Job ID: %d",
            (unsigned long)info->thread_id, info->job_id);
}

void job_thread_deleter(void* data) {
    free(data);
}

// ==================== SERVER DATA INITIALIZATION ====================

void init_server_data(void) {
    clientCnt = 0;

    for (int i = 0; i < 3; i++) {
        maxDonations[i] = 0;
    }

    for (int i = 0; i < 5; i++) {
        charities[i].totalDonationAmt = 0;
        charities[i].topDonation = 0;
        charities[i].numDonations = 0;
    }

    // Initialize buffer indices
    buffer_in = 0;
    buffer_out = 0;

    debug("Server data initialized to zero\n");
}

// ==================== LOGGING UTILITY ====================

void log_action_pc(const char* format, ...) {
    va_list args;

    pthread_mutex_lock(&log_lock);

    va_start(args, format);
    vfprintf(log_fp, format, args);
    fflush(log_fp);
    va_end(args);

    pthread_mutex_unlock(&log_lock);
}

// ==================== BUFFER OPERATIONS ====================

/**
 * Insert job into buffer (producer operation)
 *
 * Uses semaphores for synchronization:
 * 1. Wait on buffer_empty (blocks if buffer full)
 * 2. Lock buffer
 * 3. Insert job at buffer_in
 * 4. Increment buffer_in (circular)
 * 5. Unlock buffer
 * 6. Signal buffer_full
 */
void buffer_insert(job_t* job) {
    // Wait for empty slot
    sem_wait(&buffer_empty);

    // Lock buffer
    pthread_mutex_lock(&buffer_lock);

    // Insert job
    job_buffer[buffer_in] = *job;
    buffer_in = (buffer_in + 1) % BUFFER_SIZE;

    debug("Buffer insert: fd=%d, msgtype=0x%02x, buffer_in=%d\n",
          job->fd, job->msg.msgtype, buffer_in);

    // Unlock buffer
    pthread_mutex_unlock(&buffer_lock);

    // Signal that a slot is now full
    sem_post(&buffer_full);
}

/**
 * Remove job from buffer (consumer operation)
 *
 * Uses semaphores for synchronization:
 * 1. Wait on buffer_full (blocks if buffer empty)
 * 2. Lock buffer
 * 3. Remove job from buffer_out
 * 4. Increment buffer_out (circular)
 * 5. Unlock buffer
 * 6. Signal buffer_empty
 */
void buffer_remove(job_t* job) {
    // Wait for full slot
    sem_wait(&buffer_full);

    // Lock buffer
    pthread_mutex_lock(&buffer_lock);

    // Remove job
    *job = job_buffer[buffer_out];
    buffer_out = (buffer_out + 1) % BUFFER_SIZE;

    debug("Buffer remove: fd=%d, msgtype=0x%02x, buffer_out=%d\n",
          job->fd, job->msg.msgtype, buffer_out);

    // Unlock buffer
    pthread_mutex_unlock(&buffer_lock);

    // Signal that a slot is now empty
    sem_post(&buffer_empty);
}

// ==================== MAX DONATIONS MANAGEMENT ====================

/**
 * Update max donations with an individual donation amount
 *
 * NOTE: In Part 3, maxDonations tracks the 3 largest INDIVIDUAL donations
 * to any charity, NOT per-client totals like in Part 1.
 */
void update_max_donations_pc(uint64_t donation_amount) {
    if (donation_amount == 0) {
        return;
    }

    // First check with read lock if update might be needed
    pthread_rwlock_rdlock(&maxDonations_rwlock);
    int needs_update = (donation_amount > maxDonations[2]);
    pthread_rwlock_unlock(&maxDonations_rwlock);

    if (!needs_update) {
        return;
    }

    // Need to update - acquire write lock
    pthread_rwlock_wrlock(&maxDonations_rwlock);

    // Re-check and find insert position
    int insert_pos = -1;
    for (int i = 0; i < 3; i++) {
        if (donation_amount > maxDonations[i]) {
            insert_pos = i;
            break;
        }
    }

    if (insert_pos != -1) {
        // Shift values down
        for (int i = 2; i > insert_pos; i--) {
            maxDonations[i] = maxDonations[i - 1];
        }
        maxDonations[insert_pos] = donation_amount;
        debug("Updated maxDonations[%d] = %lu\n", insert_pos, donation_amount);
    }

    pthread_rwlock_unlock(&maxDonations_rwlock);
}

// ==================== PROTOCOL MESSAGE HANDLERS (JOB THREAD) ====================

/**
 * Handle DONATE message (job thread)
 *
 * Updates charity data and maxDonations.
 * Log format: "<job_threadid> <fd> DONATE <charity> <amount>\n"
 */
int handle_donate_job(int job_id, int client_fd, message_t* msg) {
    uint8_t charity_id = msg->msgdata.donation.charity;
    uint64_t amount = msg->msgdata.donation.amount;

    // Validate charity ID (0-4)
    if (charity_id >= 5) {
        error("Invalid charity ID: %d\n", charity_id);
        send_error_job(job_id, client_fd);
        return -1;
    }

    // Validate donation amount
    if (amount < 1) {
        error("Invalid donation amount: %lu\n", amount);
        send_error_job(job_id, client_fd);
        return -1;
    }

    // Update charity with fine-grain locking
    pthread_mutex_lock(&charity_locks[charity_id]);

    charities[charity_id].totalDonationAmt += amount;
    charities[charity_id].numDonations++;

    if (amount > charities[charity_id].topDonation) {
        charities[charity_id].topDonation = amount;
    }

    pthread_mutex_unlock(&charity_locks[charity_id]);

    // Update maxDonations with this individual donation
    update_max_donations_pc(amount);

    // Send response
    message_t* response = calloc(1, sizeof(message_t));
    if (!response) {
        error("Failed to allocate response\n");
        return -1;
    }

    memcpy(response, msg, sizeof(message_t));

    ssize_t bytes_written = write(client_fd, response, sizeof(message_t));
    free(response);

    if (bytes_written != sizeof(message_t)) {
        error("Failed to send DONATE response\n");
        return -1;
    }

    // Log with job thread ID
    log_action_pc("%d %d DONATE %d %lu\n", job_id, client_fd, charity_id, amount);

    debug("DONATE (job %d): charity=%d, amount=%lu\n", job_id, charity_id, amount);

    return 0;
}

/**
 * Handle CINFO message (job thread)
 * Log format: "<job_threadid> <fd> CINFO <charity>\n"
 */
int handle_cinfo_job(int job_id, int client_fd, message_t* msg) {
    uint8_t charity_id = msg->msgdata.donation.charity;

    if (charity_id >= 5) {
        error("Invalid charity ID for CINFO: %d\n", charity_id);
        send_error_job(job_id, client_fd);
        return -1;
    }

    message_t* response = calloc(1, sizeof(message_t));
    if (!response) {
        error("Failed to allocate CINFO response\n");
        return -1;
    }

    response->msgtype = CINFO;

    // Fine-grain lock for this charity
    pthread_mutex_lock(&charity_locks[charity_id]);
    response->msgdata.charityInfo.totalDonationAmt = charities[charity_id].totalDonationAmt;
    response->msgdata.charityInfo.topDonation = charities[charity_id].topDonation;
    response->msgdata.charityInfo.numDonations = charities[charity_id].numDonations;
    pthread_mutex_unlock(&charity_locks[charity_id]);

    ssize_t bytes_written = write(client_fd, response, sizeof(message_t));
    free(response);

    if (bytes_written != sizeof(message_t)) {
        error("Failed to send CINFO response\n");
        return -1;
    }

    // Log with job thread ID
    log_action_pc("%d %d CINFO %d\n", job_id, client_fd, charity_id);

    debug("CINFO (job %d): charity=%d\n", job_id, charity_id);

    return 0;
}

/**
 * Handle TOP message (job thread)
 * Log format: "<job_threadid> <fd> TOP\n"
 */
int handle_top_job(int job_id, int client_fd) {
    message_t* response = calloc(1, sizeof(message_t));
    if (!response) {
        error("Failed to allocate TOP response\n");
        return -1;
    }

    response->msgtype = TOP;

    // Read lock on maxDonations
    pthread_rwlock_rdlock(&maxDonations_rwlock);
    for (int i = 0; i < 3; i++) {
        response->msgdata.maxDonations[i] = maxDonations[i];
    }
    pthread_rwlock_unlock(&maxDonations_rwlock);

    ssize_t bytes_written = write(client_fd, response, sizeof(message_t));
    free(response);

    if (bytes_written != sizeof(message_t)) {
        error("Failed to send TOP response\n");
        return -1;
    }

    // Log with job thread ID
    log_action_pc("%d %d TOP\n", job_id, client_fd);

    debug("TOP (job %d): sent maxDonations\n", job_id);

    return 0;
}

/**
 * Send ERROR response (job thread)
 * Log format: "<job_threadid> <fd> ERROR\n"
 */
int send_error_job(int job_id, int client_fd) {
    message_t* response = calloc(1, sizeof(message_t));
    if (!response) {
        error("Failed to allocate ERROR response\n");
        return -1;
    }

    response->msgtype = ERROR;

    ssize_t bytes_written = write(client_fd, response, sizeof(message_t));
    free(response);

    if (bytes_written != sizeof(message_t)) {
        error("Failed to send ERROR response\n");
        return -1;
    }

    // Log with job thread ID
    log_action_pc("%d %d ERROR\n", job_id, client_fd);

    return 0;
}

// ==================== CLIENT THREAD FUNCTION (PRODUCER) ====================

/**
 * Client thread (producer): receives messages and puts them in buffer
 *
 * - Reads messages from client socket
 * - For LOGOUT: logs and terminates
 * - For other messages: inserts into job buffer
 */
void* client_thread_func(void* arg) {
    client_info_t* info = (client_info_t*)arg;
    int client_fd = info->client_fd;

    debug("Client thread (producer) started for fd=%d\n", client_fd);

    message_t* msg = calloc(1, sizeof(message_t));
    if (!msg) {
        error("Failed to allocate message buffer\n");
        close(client_fd);
        return NULL;
    }

    while (1) {
        if (sigint_received) {
            debug("SIGINT detected in client thread, exiting\n");
            break;
        }

        memset(msg, 0, sizeof(message_t));
        ssize_t bytes_read = read(client_fd, msg, sizeof(message_t));

        if (bytes_read < 0) {
            if (errno == EINTR) {
                if (sigint_received) {
                    debug("read() interrupted by SIGINT\n");
                    break;
                }
                continue;
            }
            error("Error reading from client: %s\n", strerror(errno));
            break;
        }

        if (bytes_read == 0) {
            debug("Client disconnected (fd=%d)\n", client_fd);
            break;
        }

        if (bytes_read != sizeof(message_t)) {
            warning("Incomplete message received: %zd bytes\n", bytes_read);
            // Create error job for job thread to handle
            job_t error_job;
            error_job.fd = client_fd;
            error_job.msg.msgtype = ERROR;
            buffer_insert(&error_job);
            continue;
        }

        // Handle LOGOUT directly in client thread
        if (msg->msgtype == LOGOUT) {
            // Log format: "<job main threadid> <fd> LOGOUT\n"
            // Using pthread_self() as the "main" thread ID for logout
            log_action_pc("%lu %d LOGOUT\n", (unsigned long)pthread_self(), client_fd);
            debug("LOGOUT: client_fd=%d\n", client_fd);
            break;
        }

        // For all other messages, insert into buffer
        job_t job;
        job.fd = client_fd;
        memcpy(&job.msg, msg, sizeof(message_t));

        buffer_insert(&job);

        debug("Client thread inserted job: fd=%d, msgtype=0x%02x\n",
              client_fd, msg->msgtype);
    }

    free(msg);
    close(client_fd);

    debug("Client thread exiting (fd=%d)\n", client_fd);

    return NULL;
}

// ==================== JOB THREAD FUNCTION (CONSUMER) ====================

/**
 * Job thread (consumer): removes jobs from buffer and processes them
 *
 * Long-lived thread that continuously:
 * 1. Removes job from buffer (blocks if empty)
 * 2. Processes the job based on message type
 */
void* job_thread_func(void* arg) {
    job_info_t* info = (job_info_t*)arg;
    int job_id = info->job_id;

    debug("Job thread %d (consumer) started\n", job_id);

    job_t job;

    while (!sigint_received) {
        // Remove job from buffer (blocks if empty)
        // Use sem_trywait or sem_timedwait to check sigint periodically

        // Try to get a job with timeout to allow checking sigint
        struct timespec ts;
        clock_gettime(CLOCK_REALTIME, &ts);
        ts.tv_sec += 1;  // 1 second timeout

        int rc = sem_timedwait(&buffer_full, &ts);
        if (rc != 0) {
            if (errno == ETIMEDOUT) {
                // Check sigint and try again
                continue;
            }
            if (errno == EINTR) {
                if (sigint_received) break;
                continue;
            }
            error("sem_timedwait error: %s\n", strerror(errno));
            continue;
        }

        // Got a job - lock buffer and remove
        pthread_mutex_lock(&buffer_lock);
        job = job_buffer[buffer_out];
        buffer_out = (buffer_out + 1) % BUFFER_SIZE;
        pthread_mutex_unlock(&buffer_lock);

        // Signal empty slot
        sem_post(&buffer_empty);

        debug("Job thread %d processing: fd=%d, msgtype=0x%02x\n",
              job_id, job.fd, job.msg.msgtype);

        // Process the job based on message type
        switch (job.msg.msgtype) {
            case DONATE:
                handle_donate_job(job_id, job.fd, &job.msg);
                break;

            case CINFO:
                handle_cinfo_job(job_id, job.fd, &job.msg);
                break;

            case TOP:
                handle_top_job(job_id, job.fd);
                break;

            case ERROR:
                send_error_job(job_id, job.fd);
                break;

            default:
                warning("Job thread %d: Unknown message type: 0x%02x\n",
                        job_id, job.msg.msgtype);
                send_error_job(job_id, job.fd);
                break;
        }
    }

    debug("Job thread %d exiting\n", job_id);

    return NULL;
}

// ==================== OUTPUT FUNCTIONS ====================

void print_charity_state_pc(void) {
    for (int i = 0; i < 5; i++) {
        pthread_mutex_lock(&charity_locks[i]);
        printf("%d, %u, %lu, %lu\n",
               i,
               charities[i].numDonations,
               charities[i].topDonation,
               charities[i].totalDonationAmt);
        pthread_mutex_unlock(&charity_locks[i]);
    }
}

void print_server_stats_pc(void) {
    fprintf(stderr, "%d\n", clientCnt);

    pthread_rwlock_rdlock(&maxDonations_rwlock);
    fprintf(stderr, "%lu, %lu, %lu\n",
            maxDonations[0], maxDonations[1], maxDonations[2]);
    pthread_rwlock_unlock(&maxDonations_rwlock);
}
