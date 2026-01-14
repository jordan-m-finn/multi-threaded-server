#define _GNU_SOURCE

#include "server.h"
#include "protocol.h"
#include "RWhelpers.h"
#include "debug.h"
#include <pthread.h>
#include <signal.h>
#include <string.h>
#include <stdarg.h>
#include <errno.h>
#include <unistd.h>

// ==================== LINKED LIST HELPER FUNCTIONS ====================

int thread_comparator(const void* a, const void* b) {
    client_info_t* info_a = (client_info_t*)a;
    client_info_t* info_b = (client_info_t*)b;
    
    if (pthread_equal(info_a->thread_id, info_b->thread_id)) {
        return 0;
    }
    return (info_a->thread_id > info_b->thread_id) ? 1 : -1;
}

void thread_printer(void* data, void* fp) {
    client_info_t* info = (client_info_t*)data;
    fprintf((FILE*)fp, "Thread ID: %lu, Client FD: %d",
            (unsigned long)info->thread_id, info->client_fd);
}

void thread_deleter(void* data) {
    free(data);
}

// ==================== SIGNAL HANDLER ====================

void sigint_handler(int sig) {
    (void)sig;
    sigint_received = 1;
}

// ==================== LOCK MANAGEMENT ====================

/**
 * Initialize all synchronization primitives for RW server
 * 
 * Locking Strategy:
 * 1. clientCnt_lock (mutex): Protects clientCnt counter
 *    - Modified by main thread (reader connections) and writer thread
 * 
 * 2. maxDonations_rwlock (rwlock): Protects maxDonations[3] array
 *    - Read by: reader threads (TOP command)
 *    - Written by: writer thread (after LOGOUT)
 * 
 * 3. charities_rwlock (rwlock): Protects charities[5] array
 *    - Read by: reader threads (CINFO, STATS commands)
 *    - Written by: writer thread (DONATE command)
 * 
 * 4. log_lock (mutex): Protects log file writes
 *    - All threads write to log
 */
int init_rw_locks(void) {
    // Initialize clientCnt mutex
    if (pthread_mutex_init(&clientCnt_lock, NULL) != 0) {
        error("Failed to initialize clientCnt_lock\n");
        return -1;
    }
    
    // Initialize maxDonations rwlock (reader preference is default)
    if (pthread_rwlock_init(&maxDonations_rwlock, NULL) != 0) {
        error("Failed to initialize maxDonations_rwlock\n");
        pthread_mutex_destroy(&clientCnt_lock);
        return -1;
    }
    
    // Initialize charities rwlock
    if (pthread_rwlock_init(&charities_rwlock, NULL) != 0) {
        error("Failed to initialize charities_rwlock\n");
        pthread_mutex_destroy(&clientCnt_lock);
        pthread_rwlock_destroy(&maxDonations_rwlock);
        return -1;
    }
    
    // Initialize log mutex
    if (pthread_mutex_init(&log_lock, NULL) != 0) {
        error("Failed to initialize log_lock\n");
        pthread_mutex_destroy(&clientCnt_lock);
        pthread_rwlock_destroy(&maxDonations_rwlock);
        pthread_rwlock_destroy(&charities_rwlock);
        return -1;
    }
    
    debug("All RW locks initialized successfully\n");
    return 0;
}

void destroy_rw_locks(void) {
    pthread_mutex_destroy(&clientCnt_lock);
    pthread_rwlock_destroy(&maxDonations_rwlock);
    pthread_rwlock_destroy(&charities_rwlock);
    pthread_mutex_destroy(&log_lock);
    debug("All RW locks destroyed\n");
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
    
    debug("Server data initialized to zero\n");
}

// ==================== LOGGING UTILITY ====================

void log_action_rw(const char* format, ...) {
    va_list args;
    
    pthread_mutex_lock(&log_lock);
    
    va_start(args, format);
    vfprintf(log_fp, format, args);
    fflush(log_fp);
    va_end(args);
    
    pthread_mutex_unlock(&log_lock);
}

// ==================== MAX DONATIONS MANAGEMENT ====================

/**
 * Update max donations using readers-writer model
 * 
 * Strategy:
 * 1. First acquire READ lock to check if update is needed
 * 2. If update needed, release read lock and acquire WRITE lock
 * 3. Re-check condition (another thread may have updated)
 * 4. Perform update if still needed
 */
void update_max_donations_rw(uint64_t total_donation) {
    if (total_donation == 0) {
        return;
    }
    
    // First check with read lock if update might be needed
    pthread_rwlock_rdlock(&maxDonations_rwlock);
    int needs_update = (total_donation > maxDonations[2]);  // Check against smallest
    pthread_rwlock_unlock(&maxDonations_rwlock);
    
    if (!needs_update) {
        return;
    }
    
    // Need to update - acquire write lock
    pthread_rwlock_wrlock(&maxDonations_rwlock);
    
    // Re-check and find insert position
    int insert_pos = -1;
    for (int i = 0; i < 3; i++) {
        if (total_donation > maxDonations[i]) {
            insert_pos = i;
            break;
        }
    }
    
    if (insert_pos != -1) {
        // Shift values down
        for (int i = 2; i > insert_pos; i--) {
            maxDonations[i] = maxDonations[i - 1];
        }
        maxDonations[insert_pos] = total_donation;
        debug("Updated maxDonations[%d] = %lu\n", insert_pos, total_donation);
    }
    
    pthread_rwlock_unlock(&maxDonations_rwlock);
}

// ==================== WRITER PROTOCOL HANDLERS ====================

/**
 * Handle DONATE message (writer only)
 * Acquires WRITE lock on charities array
 */
int handle_donate_writer(int client_fd, message_t* msg, uint64_t* total_donation) {
    uint8_t charity_id = msg->msgdata.donation.charity;
    uint64_t amount = msg->msgdata.donation.amount;
    
    // Validate charity ID (0-4)
    if (charity_id >= 5) {
        error("Invalid charity ID: %d\n", charity_id);
        send_error_rw(client_fd);
        return -1;
    }
    
    // Validate donation amount
    if (amount < 1) {
        error("Invalid donation amount: %lu\n", amount);
        send_error_rw(client_fd);
        return -1;
    }
    
    // Acquire WRITE lock on charities (coarse-grain)
    pthread_rwlock_wrlock(&charities_rwlock);
    
    charities[charity_id].totalDonationAmt += amount;
    charities[charity_id].numDonations++;
    
    if (amount > charities[charity_id].topDonation) {
        charities[charity_id].topDonation = amount;
    }
    
    pthread_rwlock_unlock(&charities_rwlock);
    
    // Update client's running total (thread-local)
    *total_donation += amount;
    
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
    
    log_action_rw("%d DONATE %d %lu\n", client_fd, charity_id, amount);
    
    debug("DONATE (writer): charity=%d, amount=%lu\n", charity_id, amount);
    
    return 0;
}

/**
 * Handle LOGOUT message from writer client
 * Updates maxDonations if needed
 */
int handle_logout_writer(int client_fd, uint64_t total_donation) {
    // Update max donations (uses RW lock internally)
    update_max_donations_rw(total_donation);
    
    log_action_rw("%d LOGOUT\n", client_fd);
    
    debug("LOGOUT (writer): fd=%d, total=%lu\n", client_fd, total_donation);
    
    return 0;
}

/**
 * Send ERROR response
 */
int send_error_rw(int client_fd) {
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
    
    log_action_rw("%d ERROR\n", client_fd);
    
    return 0;
}

// ==================== READER PROTOCOL HANDLERS ====================

/**
 * Handle CINFO message (reader only)
 * Acquires READ lock on charities array
 */
int handle_cinfo_reader(int client_fd, message_t* msg) {
    uint8_t charity_id = msg->msgdata.donation.charity;
    
    if (charity_id >= 5) {
        error("Invalid charity ID for CINFO: %d\n", charity_id);
        send_error_rw(client_fd);
        return -1;
    }
    
    message_t* response = calloc(1, sizeof(message_t));
    if (!response) {
        error("Failed to allocate CINFO response\n");
        return -1;
    }
    
    response->msgtype = CINFO;
    
    // Acquire READ lock on charities
    pthread_rwlock_rdlock(&charities_rwlock);
    response->msgdata.charityInfo.totalDonationAmt = charities[charity_id].totalDonationAmt;
    response->msgdata.charityInfo.topDonation = charities[charity_id].topDonation;
    response->msgdata.charityInfo.numDonations = charities[charity_id].numDonations;
    pthread_rwlock_unlock(&charities_rwlock);
    
    ssize_t bytes_written = write(client_fd, response, sizeof(message_t));
    free(response);
    
    if (bytes_written != sizeof(message_t)) {
        error("Failed to send CINFO response\n");
        return -1;
    }
    
    log_action_rw("%d CINFO %d\n", client_fd, charity_id);
    
    debug("CINFO (reader): charity=%d\n", charity_id);
    
    return 0;
}

/**
 * Handle TOP message (reader only)
 * Acquires READ lock on maxDonations array
 */
int handle_top_reader(int client_fd) {
    message_t* response = calloc(1, sizeof(message_t));
    if (!response) {
        error("Failed to allocate TOP response\n");
        return -1;
    }
    
    response->msgtype = TOP;
    
    // Acquire READ lock on maxDonations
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
    
    log_action_rw("%d TOP\n", client_fd);
    
    debug("TOP (reader): sent maxDonations\n");
    
    return 0;
}

/**
 * Handle STATS message (reader only)
 * Returns charity with highest and lowest total donations
 * Acquires READ lock on charities array
 */
int handle_stats_reader(int client_fd) {
    message_t* response = calloc(1, sizeof(message_t));
    if (!response) {
        error("Failed to allocate STATS response\n");
        return -1;
    }
    
    response->msgtype = STATS;
    
    uint8_t high_charity = 0;
    uint64_t high_amount = 0;
    uint8_t low_charity = 0;
    uint64_t low_amount = UINT64_MAX;
    
    // Acquire READ lock on charities (need to scan all)
    pthread_rwlock_rdlock(&charities_rwlock);
    
    for (int i = 0; i < 5; i++) {
        uint64_t total = charities[i].totalDonationAmt;
        
        if (total > high_amount) {
            high_amount = total;
            high_charity = i;
        }
        
        if (total < low_amount) {
            low_amount = total;
            low_charity = i;
        }
    }
    
    pthread_rwlock_unlock(&charities_rwlock);
    
    // Handle case where low_amount is still UINT64_MAX (all zeros)
    if (low_amount == UINT64_MAX) {
        low_amount = 0;
    }
    
    // Fill in stats response
    response->msgdata.stats.charityID_high = high_charity;
    response->msgdata.stats.charityID_low = low_charity;
    response->msgdata.stats.amount_high = high_amount;
    response->msgdata.stats.amount_low = low_amount;
    
    ssize_t bytes_written = write(client_fd, response, sizeof(message_t));
    free(response);
    
    if (bytes_written != sizeof(message_t)) {
        error("Failed to send STATS response\n");
        return -1;
    }
    
    log_action_rw("%d STATS %d:%lu %d:%lu\n", client_fd, 
                  high_charity, high_amount, low_charity, low_amount);
    
    debug("STATS (reader): high=%d:%lu, low=%d:%lu\n", 
          high_charity, high_amount, low_charity, low_amount);
    
    return 0;
}

/**
 * Handle LOGOUT message from reader client
 */
int handle_logout_reader(int client_fd) {
    log_action_rw("%d LOGOUT\n", client_fd);
    
    debug("LOGOUT (reader): fd=%d\n", client_fd);
    
    return 0;
}

// ==================== WRITER THREAD FUNCTION ====================

/**
 * Writer thread: handles donor (writer) connections one at a time
 * 
 * Creates its own listening socket and processes one donor at a time.
 * Only accepts DONATE and LOGOUT messages.
 */
void* writer_thread_func(void* arg) {
    (void)arg;  // writer_port is accessed via global
    
    debug("Writer thread started, setting up listener on port %u\n", writer_port);
    
    // Create listening socket for writers
    int listen_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd == -1) {
        error("Writer socket creation failed\n");
        return NULL;
    }
    
    struct sockaddr_in servaddr;
    memset(&servaddr, 0, sizeof(servaddr));
    servaddr.sin_family = AF_INET;
    servaddr.sin_addr.s_addr = htonl(INADDR_ANY);
    servaddr.sin_port = htons(writer_port);
    
    int opt = 1;
    if (setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
        error("Writer setsockopt failed\n");
        close(listen_fd);
        return NULL;
    }
    
    if (bind(listen_fd, (struct sockaddr*)&servaddr, sizeof(servaddr)) != 0) {
        error("Writer socket bind failed\n");
        close(listen_fd);
        return NULL;
    }
    
    if (listen(listen_fd, 1) != 0) {
        error("Writer listen failed\n");
        close(listen_fd);
        return NULL;
    }
    
    printf("Listening for writers on port %u.\n", writer_port);
    fflush(stdout);
    
    struct sockaddr_in client_addr;
    unsigned int client_addr_len = sizeof(client_addr);
    
    while (!sigint_received) {
        // Accept one writer connection at a time
        int client_fd = accept(listen_fd, (struct sockaddr*)&client_addr, &client_addr_len);
        
        if (client_fd < 0) {
            if (errno == EINTR) {
                if (sigint_received) {
                    debug("Writer thread: SIGINT received\n");
                    break;
                }
                continue;
            }
            error("Writer accept failed: %s\n", strerror(errno));
            continue;
        }
        
        debug("Writer client connected: fd=%d\n", client_fd);
        
        // Increment client count
        pthread_mutex_lock(&clientCnt_lock);
        clientCnt++;
        pthread_mutex_unlock(&clientCnt_lock);
        
        // Handle this writer client
        uint64_t total_donation = 0;
        message_t* msg = calloc(1, sizeof(message_t));
        
        if (!msg) {
            error("Failed to allocate message buffer for writer\n");
            close(client_fd);
            continue;
        }
        
        // Process messages from this writer
        while (!sigint_received) {
            memset(msg, 0, sizeof(message_t));
            ssize_t bytes_read = read(client_fd, msg, sizeof(message_t));
            
            if (bytes_read < 0) {
                if (errno == EINTR) {
                    if (sigint_received) break;
                    continue;
                }
                error("Writer read error: %s\n", strerror(errno));
                break;
            }
            
            if (bytes_read == 0) {
                debug("Writer client disconnected: fd=%d\n", client_fd);
                break;
            }
            
            if (bytes_read != sizeof(message_t)) {
                warning("Writer incomplete message: %zd bytes\n", bytes_read);
                send_error_rw(client_fd);
                continue;
            }
            
            // Process message - writer only accepts DONATE and LOGOUT
            switch (msg->msgtype) {
                case DONATE:
                    handle_donate_writer(client_fd, msg, &total_donation);
                    break;
                    
                case LOGOUT:
                    handle_logout_writer(client_fd, total_donation);
                    free(msg);
                    close(client_fd);
                    msg = NULL;
                    goto next_client;  // Break out of inner loop
                    
                default:
                    // Writer only accepts DONATE and LOGOUT
                    warning("Writer received invalid msgtype: 0x%02x\n", msg->msgtype);
                    send_error_rw(client_fd);
                    break;
            }
        }
        
        // Client disconnected without LOGOUT - still update maxDonations
        if (msg) {
            update_max_donations_rw(total_donation);
            free(msg);
            close(client_fd);
        }
        
        next_client:
        continue;
    }
    
    close(listen_fd);
    debug("Writer thread exiting\n");
    
    return NULL;
}

// ==================== READER THREAD FUNCTION ====================

/**
 * Reader thread: handles observer (reader) client
 * 
 * Multiple reader threads can run concurrently.
 * Only accepts CINFO, TOP, STATS, and LOGOUT messages.
 */
void* reader_thread_func(void* arg) {
    client_info_t* info = (client_info_t*)arg;
    int client_fd = info->client_fd;
    
    debug("Reader thread started: fd=%d\n", client_fd);
    
    message_t* msg = calloc(1, sizeof(message_t));
    if (!msg) {
        error("Failed to allocate message buffer for reader\n");
        close(client_fd);
        return NULL;
    }
    
    while (!sigint_received) {
        memset(msg, 0, sizeof(message_t));
        ssize_t bytes_read = read(client_fd, msg, sizeof(message_t));
        
        if (bytes_read < 0) {
            if (errno == EINTR) {
                if (sigint_received) break;
                continue;
            }
            error("Reader read error: %s\n", strerror(errno));
            break;
        }
        
        if (bytes_read == 0) {
            debug("Reader client disconnected: fd=%d\n", client_fd);
            break;
        }
        
        if (bytes_read != sizeof(message_t)) {
            warning("Reader incomplete message: %zd bytes\n", bytes_read);
            send_error_rw(client_fd);
            continue;
        }
        
        // Process message - reader accepts CINFO, TOP, STATS, LOGOUT
        switch (msg->msgtype) {
            case CINFO:
                handle_cinfo_reader(client_fd, msg);
                break;
                
            case TOP:
                handle_top_reader(client_fd);
                break;
                
            case STATS:
                handle_stats_reader(client_fd);
                break;
                
            case LOGOUT:
                handle_logout_reader(client_fd);
                free(msg);
                close(client_fd);
                return NULL;
                
            default:
                // Reader doesn't accept DONATE
                warning("Reader received invalid msgtype: 0x%02x\n", msg->msgtype);
                send_error_rw(client_fd);
                break;
        }
    }
    
    free(msg);
    close(client_fd);
    
    debug("Reader thread exiting: fd=%d\n", client_fd);
    
    return NULL;
}

// ==================== OUTPUT FUNCTIONS ====================

void print_charity_state_rw(void) {
    pthread_rwlock_rdlock(&charities_rwlock);
    for (int i = 0; i < 5; i++) {
        printf("%d, %u, %lu, %lu\n",
               i,
               charities[i].numDonations,
               charities[i].topDonation,
               charities[i].totalDonationAmt);
    }
    pthread_rwlock_unlock(&charities_rwlock);
}

void print_server_stats_rw(void) {
    pthread_mutex_lock(&clientCnt_lock);
    fprintf(stderr, "%d\n", clientCnt);
    pthread_mutex_unlock(&clientCnt_lock);
    
    pthread_rwlock_rdlock(&maxDonations_rwlock);
    fprintf(stderr, "%lu, %lu, %lu\n",
            maxDonations[0], maxDonations[1], maxDonations[2]);
    pthread_rwlock_unlock(&maxDonations_rwlock);
}
