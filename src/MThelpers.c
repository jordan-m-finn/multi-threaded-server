#define _GNU_SOURCE  // Required for pthread_tryjoin_np

#include "server.h"
#include "protocol.h"
#include <pthread.h>
#include <signal.h>
#include "MThelpers.h"
#include "debug.h"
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

int init_locks(void) {
    if (pthread_mutex_init(&stats_lock, NULL) != 0) {
        error("Failed to initialize stats_lock\n");
        return -1;
    }

    for (int i = 0; i < 5; i++) {
        if (pthread_mutex_init(&charity_locks[i], NULL) != 0) {
            error("Failed to initialize charity_locks[%d]\n", i);
            pthread_mutex_destroy(&stats_lock);
            for (int j = 0; j < i; j++) {
                pthread_mutex_destroy(&charity_locks[j]);
            }
            return -1;
        }
    }

    if (pthread_mutex_init(&log_lock, NULL) != 0) {
        error("Failed to initialize log_lock\n");
        pthread_mutex_destroy(&stats_lock);
        for (int i = 0; i < 5; i++) {
            pthread_mutex_destroy(&charity_locks[i]);
        }
        return -1;
    }

    debug("All locks initialized successfully\n");
    return 0;
}

void destroy_locks(void) {
    pthread_mutex_destroy(&stats_lock);
    for (int i = 0; i < 5; i++) {
        pthread_mutex_destroy(&charity_locks[i]);
    }
    pthread_mutex_destroy(&log_lock);
    debug("All locks destroyed\n");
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

void log_action(const char* format, ...) {
    va_list args;

    pthread_mutex_lock(&log_lock);

    va_start(args, format);
    vfprintf(log_fp, format, args);
    fflush(log_fp);
    va_end(args);

    pthread_mutex_unlock(&log_lock);
}

// ==================== TOP DONATIONS MANAGEMENT ====================

void update_max_donations(uint64_t total_donation) {
    if (total_donation == 0) {
        return;
    }

    pthread_mutex_lock(&stats_lock);

    int insert_pos = -1;
    for (int i = 0; i < 3; i++) {
        if (total_donation > maxDonations[i]) {
            insert_pos = i;
            break;
        }
    }

    if (insert_pos != -1) {
        for (int i = 2; i > insert_pos; i--) {
            maxDonations[i] = maxDonations[i - 1];
        }
        maxDonations[insert_pos] = total_donation;
        debug("Updated maxDonations[%d] = %lu\n", insert_pos, total_donation);
    }

    pthread_mutex_unlock(&stats_lock);
}

// ==================== PROTOCOL MESSAGE HANDLERS ====================

int handle_donate(int client_fd, message_t* msg, uint64_t* total_donation) {
    uint8_t charity_id = msg->msgdata.donation.charity;
    uint64_t amount = msg->msgdata.donation.amount;

    // Validate charity ID (0-4)
    if (charity_id >= 5) {
        error("Invalid charity ID: %d\n", charity_id);
        send_error(client_fd);
        return -1;
    }

    // Validate donation amount (must be at least $1)
    if (amount < 1) {
        error("Invalid donation amount: %lu\n", amount);
        send_error(client_fd);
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

    // Update client's running total
    *total_donation += amount;

    // Send success response (echo back the message)
    message_t* response = calloc(1, sizeof(message_t));
    if (!response) {
        error("Failed to allocate response message\n");
        return -1;
    }

    memcpy(response, msg, sizeof(message_t));

    ssize_t bytes_written = write(client_fd, response, sizeof(message_t));
    free(response);

    if (bytes_written != sizeof(message_t)) {
        error("Failed to send DONATE response\n");
        return -1;
    }

    // Log the action
    log_action("%d DONATE %d %lu\n", client_fd, charity_id, amount);

    debug("DONATE: charity=%d, amount=%lu, client_total=%lu\n",
          charity_id, amount, *total_donation);

    return 0;
}

int handle_cinfo(int client_fd, message_t* msg) {
    uint8_t charity_id = msg->msgdata.donation.charity;

    if (charity_id >= 5) {
        error("Invalid charity ID for CINFO: %d\n", charity_id);
        send_error(client_fd);
        return -1;
    }

    message_t* response = calloc(1, sizeof(message_t));
    if (!response) {
        error("Failed to allocate CINFO response\n");
        return -1;
    }

    response->msgtype = CINFO;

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

    log_action("%d CINFO %d\n", client_fd, charity_id);

    debug("CINFO: charity=%d\n", charity_id);

    return 0;
}

int handle_top(int client_fd) {
    message_t* response = calloc(1, sizeof(message_t));
    if (!response) {
        error("Failed to allocate TOP response\n");
        return -1;
    }

    response->msgtype = TOP;

    pthread_mutex_lock(&stats_lock);
    for (int i = 0; i < 3; i++) {
        response->msgdata.maxDonations[i] = maxDonations[i];
    }
    pthread_mutex_unlock(&stats_lock);

    ssize_t bytes_written = write(client_fd, response, sizeof(message_t));
    free(response);

    if (bytes_written != sizeof(message_t)) {
        error("Failed to send TOP response\n");
        return -1;
    }

    log_action("%d TOP\n", client_fd);

    debug("TOP: sent maxDonations\n");

    return 0;
}

int handle_logout(int client_fd, uint64_t total_donation) {
    // Update top 3 donations if this client qualifies
    update_max_donations(total_donation);

    log_action("%d LOGOUT\n", client_fd);

    debug("LOGOUT: client_fd=%d, total_donation=%lu\n", client_fd, total_donation);

    return 0;
}

int send_error(int client_fd) {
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

    log_action("%d ERROR\n", client_fd);

    return 0;
}

// ==================== CLIENT THREAD FUNCTION ====================

void* client_thread_func(void* arg) {
    client_info_t* info = (client_info_t*)arg;
    int client_fd = info->client_fd;

    debug("Client thread started for fd=%d\n", client_fd);

    uint64_t total_donation = 0;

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
            send_error(client_fd);
            continue;
        }

        switch (msg->msgtype) {
            case DONATE:
                handle_donate(client_fd, msg, &total_donation);
                break;

            case CINFO:
                handle_cinfo(client_fd, msg);
                break;

            case TOP:
                handle_top(client_fd);
                break;

            case LOGOUT:
                handle_logout(client_fd, total_donation);
                free(msg);
                close(client_fd);
                return NULL;

            default:
                warning("Unknown message type: 0x%02x\n", msg->msgtype);
                send_error(client_fd);
                break;
        }

        if (sigint_received) {
            debug("SIGINT detected after message processing\n");
            break;
        }
    }

    // Clean exit - update top donations
    update_max_donations(total_donation);

    free(msg);
    close(client_fd);

    debug("Client thread exiting (fd=%d, total_donation=%lu)\n",
          client_fd, total_donation);

    return NULL;
}

// ==================== OUTPUT FUNCTIONS ====================

void print_charity_state(void) {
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

void print_server_stats(void) {
    pthread_mutex_lock(&stats_lock);
    fprintf(stderr, "%d\n", clientCnt);
    fprintf(stderr, "%lu, %lu, %lu\n",
            maxDonations[0], maxDonations[1], maxDonations[2]);
    pthread_mutex_unlock(&stats_lock);
}
