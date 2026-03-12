#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <unistd.h>
#include <time.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <ctype.h>

#define MAX_ACCOUNTS 10
#define MAX_TRANSACTIONS 20
#define PIPE_READ 0
#define PIPE_WRITE 1
#define MSG_SIZE 256  // Fixed size for log messages

// Account structure
typedef struct {
    int account_id;
    double balance;
    pthread_mutex_t mutex;
} Account;

// Transaction structure
typedef struct {
    int transaction_id;
    int account_id;
    char type[10];
    double amount;
    int atm_id;
    int burst_time;
} Transaction;

// Global variables
Account accounts[MAX_ACCOUNTS];
Transaction transaction_queue[MAX_TRANSACTIONS];
int queue_size = 0;
int transaction_counter = 1;
int log_pipe[2];
pthread_mutex_t queue_mutex = PTHREAD_MUTEX_INITIALIZER;
pthread_mutex_t resource1 = PTHREAD_MUTEX_INITIALIZER;
pthread_mutex_t resource2 = PTHREAD_MUTEX_INITIALIZER;

// Function prototypes
void initialize_accounts();
void process_transaction(Transaction* trans);
void fcfs_schedule();
int compare_sjf(const void* a, const void* b);
void sjf_schedule();
void add_transaction(Transaction trans);
void simulate_deadlock();
void log_transaction(const char* message);
void manual_transaction_entry();
void display_accounts();
void clear_buffer();

// Helper to clear input buffer
void clear_buffer() {
    int c;
    while ((c = getchar()) != '\n' && c != EOF);
}

// Initialize accounts
void initialize_accounts() {
    for (int i = 0; i < MAX_ACCOUNTS; i++) {
        accounts[i].account_id = i + 1;
        accounts[i].balance = 1000.0;
        pthread_mutex_init(&accounts[i].mutex, NULL);
    }
    printf("✓ Initialized %d accounts with $1000 each\n", MAX_ACCOUNTS);
}

// Display accounts
void display_accounts() {
    printf("\n=== Account Balances ===\n");
    for (int i = 0; i < MAX_ACCOUNTS; i++) {
        printf("Account %d: $%.2f\n", accounts[i].account_id, accounts[i].balance);
    }
}

// Log transaction to pipe (FIXED: Uses fixed size)
void log_transaction(const char* message) {
    char fixed_buffer[MSG_SIZE];
    memset(fixed_buffer, 0, MSG_SIZE); // Clear buffer with zeros
    strncpy(fixed_buffer, message, MSG_SIZE - 1); // Copy string safely

    // Write exactly MSG_SIZE bytes
    write(log_pipe[PIPE_WRITE], fixed_buffer, MSG_SIZE);
}

// Add transaction to queue
void add_transaction(Transaction trans) {
    pthread_mutex_lock(&queue_mutex);
    if (queue_size < MAX_TRANSACTIONS) {
        transaction_queue[queue_size++] = trans;
        printf("✓ Transaction %d added to queue\n", trans.transaction_id);
    } else {
        printf("✗ Queue full!\n");
    }
    pthread_mutex_unlock(&queue_mutex);
}

// Manual transaction entry with VALIDATION
void manual_transaction_entry() {
    printf("\n=== Enter Transactions ===\n");

    int num;
    while (1) {
        printf("Number of transactions (1-%d): ", MAX_TRANSACTIONS - queue_size);
        if (scanf("%d", &num) == 1 && num > 0 && num <= (MAX_TRANSACTIONS - queue_size)) {
            break;
        }
        printf("✗ Invalid input. Please enter a number between 1 and %d.\n", MAX_TRANSACTIONS - queue_size);
        clear_buffer();
    }

    for (int i = 0; i < num; i++) {
        Transaction trans;
        int type_choice;
        int valid_input = 0;

        printf("\n--- Transaction %d of %d ---\n", i + 1, num);

        // Validate Account ID
        valid_input = 0;
        while (!valid_input) {
            printf("Account ID (1-%d): ", MAX_ACCOUNTS);
            if (scanf("%d", &trans.account_id) == 1) {
                if (trans.account_id >= 1 && trans.account_id <= MAX_ACCOUNTS) {
                    valid_input = 1;
                } else {
                    printf("✗ Account ID out of range.\n");
                }
            } else {
                printf("✗ Invalid input. Enter a number.\n");
                clear_buffer();
            }
        }

        // Validate Type
        valid_input = 0;
        while (!valid_input) {
            printf("Type (1=Deposit, 2=Withdraw): ");
            if (scanf("%d", &type_choice) == 1) {
                if (type_choice == 1) {
                    strcpy(trans.type, "deposit");
                    valid_input = 1;
                } else if (type_choice == 2) {
                    strcpy(trans.type, "withdraw");
                    valid_input = 1;
                } else {
                    printf("✗ Invalid choice. Enter 1 or 2.\n");
                }
            } else {
                printf("✗ Invalid input. Enter a number.\n");
                clear_buffer();
            }
        }

        // Validate Amount
        valid_input = 0;
        while (!valid_input) {
            printf("Amount: $");
            if (scanf("%lf", &trans.amount) == 1) {
                if (trans.amount > 0) {
                    valid_input = 1;
                } else {
                    printf("✗ Amount must be positive.\n");
                }
            } else {
                printf("✗ Invalid input. Enter a valid number (e.g., 50.00).\n");
                clear_buffer();
            }
        }

        // Validate Burst Time
        valid_input = 0;
        while (!valid_input) {
            printf("Burst Time (1-10): ");
            if (scanf("%d", &trans.burst_time) == 1) {
                if (trans.burst_time >= 1 && trans.burst_time <= 10) {
                    valid_input = 1;
                } else {
                    printf("✗ Burst time must be between 1 and 10.\n");
                }
            } else {
                printf("✗ Invalid input. Enter a number.\n");
                clear_buffer();
            }
        }

        // Validate ATM ID
        valid_input = 0;
        while (!valid_input) {
            printf("ATM ID: ");
            if (scanf("%d", &trans.atm_id) == 1) {
                valid_input = 1;
            } else {
                printf("✗ Invalid input. Enter a numeric ID.\n");
                clear_buffer();
            }
        }

        trans.transaction_id = transaction_counter++;
        add_transaction(trans);
    }

    printf("\n✓ %d transactions entered successfully.\n", num);
}

// Process transaction with mutex
void process_transaction(Transaction* trans) {
    int acc_idx = trans->account_id - 1;

    pthread_mutex_lock(&accounts[acc_idx].mutex);

    char log_msg[MSG_SIZE];

    if (strcmp(trans->type, "deposit") == 0) {
        accounts[acc_idx].balance += trans->amount;
        snprintf(log_msg, sizeof(log_msg),
                "[ATM %d] Transaction %d: Deposited $%.2f to Account %d | Balance: $%.2f",
                trans->atm_id, trans->transaction_id, trans->amount,
                trans->account_id, accounts[acc_idx].balance);
    } else {
        if (accounts[acc_idx].balance >= trans->amount) {
            accounts[acc_idx].balance -= trans->amount;
            snprintf(log_msg, sizeof(log_msg),
                    "[ATM %d] Transaction %d: Withdrew $%.2f from Account %d | Balance: $%.2f",
                    trans->atm_id, trans->transaction_id, trans->amount,
                    trans->account_id, accounts[acc_idx].balance);
        } else {
            snprintf(log_msg, sizeof(log_msg),
                    "[ATM %d] Transaction %d: FAILED - Insufficient funds (Balance: $%.2f)",
                    trans->atm_id, trans->transaction_id, accounts[acc_idx].balance);
        }
    }

    printf("%s\n", log_msg);
    log_transaction(log_msg);

    // Simulate processing time
    usleep(trans->burst_time * 100000);

    pthread_mutex_unlock(&accounts[acc_idx].mutex);
}

// FCFS Scheduling
void fcfs_schedule() {
    printf("\n=== FCFS Scheduling ===\n");
    for (int i = 0; i < queue_size; i++) {
        process_transaction(&transaction_queue[i]);
    }
}

// Comparator for SJF
int compare_sjf(const void* a, const void* b) {
    return ((Transaction*)a)->burst_time - ((Transaction*)b)->burst_time;
}

// SJF Scheduling
void sjf_schedule() {
    printf("\n=== SJF Scheduling ===\n");
    qsort(transaction_queue, queue_size, sizeof(Transaction), compare_sjf);

    for (int i = 0; i < queue_size; i++) {
        process_transaction(&transaction_queue[i]);
    }
}

// Simulate deadlock
void simulate_deadlock() {
    printf("\n=== Deadlock Simulation ===\n");

    pid_t pid = fork();

    if (pid == 0) {
        // Child Process
        printf("ATM 1 (Child): Attempting to acquire Resource 1...\n");
        pthread_mutex_lock(&resource1);
        printf("ATM 1 (Child): Acquired Resource 1. Working...\n");
        sleep(1);

        printf("ATM 1 (Child): Waiting for Resource 2...\n");
        pthread_mutex_lock(&resource2); // Will block here

        printf("ATM 1: Acquired Resource 2\n");
        pthread_mutex_unlock(&resource2);
        pthread_mutex_unlock(&resource1);
        exit(0);
    } else {
        // Parent Process
        usleep(500000); // Ensure child grabs Res 1 first
        printf("ATM 2 (Parent): Attempting to acquire Resource 2...\n");
        pthread_mutex_lock(&resource2);
        printf("ATM 2 (Parent): Acquired Resource 2. Working...\n");
        sleep(1);

        printf("ATM 2 (Parent): Waiting for Resource 1...\n");

        // Deadlock Detection logic (simulated)
        printf("\n>>> SYSTEM MONITOR: DEADLOCK DETECTED! <<<\n");
        printf("   - Process %d holds Resource 1, wants Resource 2\n", pid);
        printf("   - Process %d holds Resource 2, wants Resource 1\n", getpid());
        printf("   - Action: Terminating child process to recover.\n");

        kill(pid, SIGKILL); // Kill child to resolve deadlock
        wait(NULL);

        pthread_mutex_unlock(&resource2);
        printf(">>> Deadlock Resolved. System recovered.\n");
    }
}

int main() {
    srand(time(NULL));

    if (pipe(log_pipe) == -1) {
        perror("Pipe failed");
        exit(1);
    }

    printf("╔════════════════════════════════════════╗\n");
    printf("║  Bank Transaction Processing System    ║\n");
    printf("╚════════════════════════════════════════╝\n\n");

    initialize_accounts();
    display_accounts();

    int choice;
    int running = 1;

    while (running) {
        printf("\n╔════════════════════════════════════════╗\n");
        printf("║             MAIN MENU                  ║\n");
        printf("╚════════════════════════════════════════╝\n");
        printf("1. Perform Transactions\n");
        printf("2. Simulate Deadlock\n");
        printf("3. Exit\n");
        printf("Enter choice: ");

        // Validate Menu Choice
        if (scanf("%d", &choice) != 1) {
            printf("✗ Invalid input. Please enter a number.\n");
            clear_buffer();
            continue;
        }

        switch (choice) {
            case 1: {
                // Perform Transactions
                manual_transaction_entry();

                if (queue_size == 0) {
                    printf("\n✗ No transactions to process!\n");
                    break;
                }

                int sched_choice;
                int valid_sched = 0;
                while (!valid_sched) {
                    printf("\nSelect Scheduler:\n");
                    printf("1. FCFS (First Come First Served)\n");
                    printf("2. SJF (Shortest Job First)\n");
                    printf("Choice: ");
                    if (scanf("%d", &sched_choice) == 1) {
                        if (sched_choice == 1 || sched_choice == 2) valid_sched = 1;
                        else printf("✗ Invalid choice. Select 1 or 2.\n");
                    } else {
                        printf("✗ Invalid input.\n");
                        clear_buffer();
                    }
                }

                if (sched_choice == 1) {
                    fcfs_schedule();
                } else {
                    sjf_schedule();
                }

                // Show updated balances
                display_accounts();

                // Read logs via pipe (FIXED READ LOGIC)
                close(log_pipe[PIPE_WRITE]);
                pid_t log_pid = fork();

                if (log_pid == 0) {
                    char buffer[MSG_SIZE];
                    printf("\n=== Transaction Logs (Reading from Pipe) ===\n");
                    // Read exactly MSG_SIZE bytes
                    while (read(log_pipe[PIPE_READ], buffer, MSG_SIZE) > 0) {
                        printf("%s\n", buffer);
                    }
                    exit(0);
                } else {
                    wait(NULL);
                }

                // Reopen pipe for next transactions
                close(log_pipe[PIPE_READ]);
                if (pipe(log_pipe) == -1) {
                    perror("Pipe failed");
                    exit(1);
                }

                queue_size = 0; // Clear queue
                break;
            }

            case 2:
                simulate_deadlock();
                break;

            case 3:
                printf("\n✓ Exiting system...\n");
                running = 0;
                break;

            default:
                printf("\n✗ Invalid choice!\n");
        }
    }

    // Cleanup
    for (int i = 0; i < MAX_ACCOUNTS; i++) {
        pthread_mutex_destroy(&accounts[i].mutex);
    }
    pthread_mutex_destroy(&queue_mutex);
    pthread_mutex_destroy(&resource1);
    pthread_mutex_destroy(&resource2);
    close(log_pipe[PIPE_READ]);
    close(log_pipe[PIPE_WRITE]);

    printf("System terminated.\n");

   return 0;
}