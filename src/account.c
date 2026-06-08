#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <arpa/inet.h>

#include "account.h"
#include "debug.h"

struct account
{
	funds_t balance;
	quantity_t inventory;
	char *username;
	pthread_mutex_t mutex;
};

typedef struct account_map
{
	ACCOUNT *accounts[MAX_ACCOUNTS];
	int count;
	pthread_mutex_t mutex;
} ACCOUNT_MAP;

static ACCOUNT_MAP acc_map;



int accounts_init(void)
{
	debug("Initialize accounts");

	for(int i =0; i< MAX_ACCOUNTS; i++)
	{
		acc_map.accounts[i] = NULL;
	}

	acc_map.count = 0;

	if(pthread_mutex_init(&acc_map.mutex, NULL) !=0)
	{
		error("Failed to initialize account map mutex");
		return -1;
	}
	return 0;
}

void accounts_fini(void)
{
	debug("Finalize accounts");

	pthread_mutex_lock(&acc_map.mutex);

	for(int i=0; i < MAX_ACCOUNTS; i++)
	{
		if(acc_map.accounts[i] != NULL)
		{
			ACCOUNT *acc = acc_map.accounts[i];
			debug("Deleting account %p %s", acc, acc->username);

			pthread_mutex_destroy(&acc->mutex);
			free(acc->username);
			free(acc);
			acc_map.accounts[i] = NULL;
		}
	}
	pthread_mutex_unlock(&acc_map.mutex);
	pthread_mutex_destroy(&acc_map.mutex);
}

ACCOUNT *account_lookup(char *name)
{
	if(name == NULL)
	{
		return NULL;
	}

	pthread_mutex_lock(&acc_map.mutex);

	for(int i =0; i< MAX_ACCOUNTS; i++)
	{
		if(acc_map.accounts[i] != NULL)
		{
			if(strcmp(acc_map.accounts[i]->username, name) == 0)
			{
				ACCOUNT *acc = acc_map.accounts[i];
				pthread_mutex_unlock(&acc_map.mutex);
				debug("Found existing account %p %s", acc, name);
				return acc;
			}
		}
	}

	if(acc_map.count >= MAX_ACCOUNTS)
	{
		pthread_mutex_unlock(&acc_map.mutex);
		error("Cannot create account %s because already reached max accounts", name);
		return NULL;
	}

	ACCOUNT *account = malloc(sizeof(ACCOUNT));
	if(account == NULL)
	{
		pthread_mutex_unlock(&acc_map.mutex);
		error("Failed to alloc mem for account %s", name);
		return NULL;
	}

	account->username = strdup(name);
	if(account->username == NULL)
	{
		free(account);
		pthread_mutex_unlock(&acc_map.mutex);
		error("Failed to alloc mem for username of %s", name);
		return NULL;
	}

	account->balance = 0;
	account->inventory = 0;

	if(pthread_mutex_init(&account->mutex, NULL) != 0)
	{
		free(account->username);
		free(account);
		pthread_mutex_unlock(&acc_map.mutex);
		error("failed to initialize mutex for account %s", name);
		return NULL;
	}

	for (int i = 0; i < MAX_ACCOUNTS; ++i)
	{
		if(acc_map.accounts[i] == NULL)
		{
			acc_map.accounts[i] = account;
			acc_map.count++;
			break;
		}
	}
	debug("Crreated new account %p %s", account, name);
	pthread_mutex_unlock(&acc_map.mutex);
	return account;
}

void account_increase_balance(ACCOUNT *account, funds_t amount)
{
	if(account == NULL)
	{
		return;
	}

	pthread_mutex_lock(&account->mutex);

	funds_t old = account->balance;
	account->balance += amount;

	debug("Increase balance of account %s from %u to %u", account->username, old, account->balance);
	pthread_mutex_unlock(&account->mutex);
	(void)old;
}

int account_decrease_balance(ACCOUNT *account, funds_t amount)
{
	if(account == NULL)
	{
		return -1;
	}

	pthread_mutex_lock(&account->mutex);

	if(account->balance < amount)
	{
		debug("Account %s balance of %u is less than debit amount %u", account->username, account->balance, amount);
		pthread_mutex_unlock(&account->mutex);
		return -1;
	}

	funds_t old = account->balance;
	account->balance -= amount;
	debug("Account %s balance of %u decreased to %u", account->username, old, account->balance);

	pthread_mutex_unlock(&account->mutex);
	(void)old;
	return 0;
}



void account_increase_inventory(ACCOUNT *account, quantity_t quantity)
{
	if(account == NULL)
	{
		return;
	}
	pthread_mutex_lock(&account->mutex);

	quantity_t old = account->inventory;
	account->inventory += quantity;
	debug("Increase inventory of account %s from %u to %u", account->username, old, account->inventory);
	pthread_mutex_unlock(&account->mutex);
	(void)old;
}



int account_decrease_inventory(ACCOUNT *account, quantity_t quantity)
{
	if(account == NULL)
	{
		return -1;
	}
	pthread_mutex_lock(&account->mutex);

	if(account->inventory < quantity)
	{
		debug("Account %s inventory of %u is less than debit amount %u", account->username, account->inventory, quantity);
		pthread_mutex_unlock(&account->mutex);
		return -1;
	}

	quantity_t old = account->inventory;
	account->inventory -= quantity;
	debug("Account %s inventory decreased from %u to %u", account->username, old, account->inventory);
	(void)old;
	pthread_mutex_unlock(&account->mutex);
	return 0;
}

void account_get_status(ACCOUNT *account, BRS_STATUS_INFO *infop)
{
	if(account == NULL || infop == NULL)
	{
		return;
	}

	pthread_mutex_lock(&account->mutex);

	infop->balance = htonl(account->balance);
	infop->inventory = htonl(account->inventory);
	pthread_mutex_unlock(&account->mutex);
}