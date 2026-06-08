#include <stdlib.h>
#include <pthread.h>
#include <semaphore.h>
#include <string.h>
#include <arpa/inet.h>

#include "account.h"
#include "exchange.h"
#include "debug.h"



typedef enum
{
	ORDER_BUY = 1,
	ORDER_SELL = 2
} ORDER_TYPE;


typedef struct order
{
	orderid_t id;
	TRADER *trader;
	quantity_t quantity;
	funds_t price;
	ORDER_TYPE type;
	struct order *next;
	struct order *prev;
} ORDER;


struct exchange
{
	ORDER *buy_orders;
	ORDER *sell_orders;
	orderid_t next_id;
	funds_t prev_price;
	pthread_mutex_t mutex;
	sem_t sem;
	pthread_t thread;
	int shutdown;
};


static void *matchmaker_thread(void *arg);

EXCHANGE *exchange_init()
{
	EXCHANGE *ex = malloc(sizeof(EXCHANGE));
	if(ex == NULL)
	{
		error("Failed to alloc exchange");
		return NULL;
	}

	ex->buy_orders = NULL;
	ex->sell_orders = NULL;
	ex->next_id = 1;
	ex->prev_price = 0;
	ex->shutdown = 0;

	if(pthread_mutex_init(&ex->mutex, NULL) != 0)
	{
		error("Exchange mutex init failed");
		free(ex);
		return NULL;
	}

	if(sem_init(&ex->sem, 0, 0) != 0)
	{
		error("Matchmaker semaphore init failed");
		pthread_mutex_destroy(&ex->mutex);
		free(ex);
		return NULL;
	}

	if(pthread_create(&ex->thread, NULL, matchmaker_thread, ex) != 0)
	{
		error("Failed to create matchmaker thread");
		sem_destroy(&ex->sem);
		pthread_mutex_destroy(&ex->mutex);
		free(ex);
		return NULL;
	}

	debug("Initialized exchange %p", ex);
	return ex;
}

void exchange_fini(EXCHANGE *xchg)
{
	if(xchg == NULL)
	{
		return;
	}
	debug("Finalizing exchange %p", xchg);
	pthread_mutex_lock(&xchg->mutex);

	xchg->shutdown = 1;
	sem_post(&xchg->sem);

	pthread_mutex_unlock(&xchg->mutex);

	debug("Waiting for matchmaker to terminate");
	pthread_join(xchg->thread, NULL);
	debug("Matchmaker terminated");

	pthread_mutex_lock(&xchg->mutex);

	ORDER *order = xchg->buy_orders;
	while(order != NULL)
	{
		ORDER *next = order->next;

		ACCOUNT *acc = trader_get_account(order->trader);
		funds_t refund = order->quantity * order->price;
		account_increase_balance(acc, refund);

		trader_unref(order->trader, "order being freed during exchange finalization");
		free(order);
		order = next;
	}

	order = xchg->sell_orders;
	while(order != NULL)
	{
		ORDER *next = order->next;
		ACCOUNT *acc = trader_get_account(order->trader);
		account_increase_inventory(acc, order->quantity);

		trader_unref(order->trader, "order being freed during exchange finalization");
		free(order);
		order = next;
	}
	pthread_mutex_unlock(&xchg->mutex);
	pthread_mutex_destroy(&xchg->mutex);
	sem_destroy(&xchg->sem);
	free(xchg);
}

void exchange_get_status(EXCHANGE *xchg, ACCOUNT *account, BRS_STATUS_INFO *infop)
{
	if(xchg == NULL || infop ==NULL)
	{
		return;
	}

	pthread_mutex_lock(&xchg->mutex);

	funds_t highest_price = 0;
	if(xchg->buy_orders != NULL)
	{
		highest_price = xchg->buy_orders->price;
	}

	funds_t ask = 0;
	if(xchg->sell_orders != NULL)
	{
		ask = xchg->sell_orders->price;
	}

	funds_t last = xchg->prev_price;
	debug("Getting status of exchange %p", xchg);
	pthread_mutex_unlock(&xchg->mutex);

	infop->bid = htonl(highest_price);
	infop->ask = htonl(ask);
	infop->last = htonl(last);

	if(account != NULL)
	{
		account_get_status(account, infop);
	}
	else
	{
		infop->balance = 0;
		infop->inventory = 0;
	}
}

static void *matchmaker_thread(void *arg)
{
	EXCHANGE *xchg = (EXCHANGE *)arg;
	debug("Matchmaking starting for exchange %p", xchg);

	while(1)
	{
		debug("Matchmaker sleeping for exchange %p", xchg);
		sem_wait(&xchg->sem);

		pthread_mutex_lock(&xchg->mutex);
		debug("Matchmaker active for exchange %p", xchg);

		if(xchg->shutdown)
		{
			debug("Matchmaker terminating for exchange %p", xchg);
			pthread_mutex_unlock(&xchg->mutex);
			break;
		}

		while(xchg->buy_orders != NULL && xchg->sell_orders != NULL)
		{
			ORDER *buy = xchg->buy_orders;
			ORDER *sell = xchg->sell_orders;

			if(buy->price < sell->price)
			{
				debug("No possible trades found");
				break;
			}

			funds_t trade_price;
			if(xchg->prev_price >= sell->price && xchg->prev_price <= buy->price)
			{
				trade_price = xchg->prev_price;
			}
			else if(xchg->prev_price < sell->price)
			{
				trade_price = sell->price;
			}
			else
			{
				trade_price = buy->price;
			}

			quantity_t quant = buy->quantity < sell->quantity ? buy->quantity : sell->quantity;
			debug("Matchmaker executing trade for quantity %u at price %u (sell %u buy %u)", quant, trade_price, sell->id, buy->id);

			buy->quantity -= quant;
			sell->quantity -= quant;

			ACCOUNT *buyer_acc = trader_get_account(buy->trader);
			ACCOUNT *seller_acc = trader_get_account(sell->trader);

			funds_t profit = quant * trade_price;
			account_increase_balance(seller_acc, profit);
			account_increase_inventory(buyer_acc, quant);

			funds_t max = quant * buy->price;
			funds_t actual = quant * trade_price;
			if(max > actual)
			{
				funds_t refund = max - actual;
				account_increase_balance(buyer_acc, refund);
			}

			TRADER *buyer = buy->trader;
			TRADER *seller = sell->trader;
			orderid_t buy_id = buy->id;
			orderid_t sell_id = sell->id;

			int buys_completed = 0;
			int sells_completed = 0;

			if(buy->quantity == 0)
			{
				xchg->buy_orders = buy->next;
				if(xchg->buy_orders != NULL)
				{
					xchg->buy_orders->prev = NULL;
				}
				buys_completed = 1;
			}

			if(sell->quantity == 0)
			{
				xchg->sell_orders = sell->next;
				if(xchg->sell_orders != NULL)
				{
					xchg->sell_orders->prev = NULL;
				}
				sells_completed = 1;
			}
			xchg->prev_price = trade_price;

			pthread_mutex_unlock(&xchg->mutex);

			//create packet for buys
			BRS_PACKET_HEADER buy_hdr;
			memset(&buy_hdr, 0, sizeof(buy_hdr));
			buy_hdr.type = BRS_BOUGHT_PKT;
			buy_hdr.size = htons(sizeof(BRS_NOTIFY_INFO));

			BRS_NOTIFY_INFO buy_info;
			memset(&buy_info, 0, sizeof(buy_info));

			buy_info.buyer = htonl(buy_id);
			buy_info.seller = 0;
			buy_info.quantity = htonl(quant);
			buy_info.price = htonl(trade_price);
			trader_send_packet(buyer, &buy_hdr, &buy_info);

			//create packet for sales
			BRS_PACKET_HEADER sold_hdr;
			memset(&sold_hdr, 0, sizeof(sold_hdr));
			sold_hdr.type = BRS_SOLD_PKT;
			sold_hdr.size = htons(sizeof(BRS_NOTIFY_INFO));

			BRS_NOTIFY_INFO sold_info;
			memset(&sold_info, 0, sizeof(sold_info));

			sold_info.buyer = 0;
			sold_info.seller = htonl(sell_id);
			sold_info.quantity = htonl(quant);
			sold_info.price = htonl(trade_price);
			trader_send_packet(seller, &sold_hdr, &sold_info);

			//create trade packets
			BRS_PACKET_HEADER trade_hdr;
			memset(&trade_hdr, 0, sizeof(trade_hdr));
			trade_hdr.type = BRS_TRADED_PKT;
			trade_hdr.size = htons(sizeof(BRS_NOTIFY_INFO));

			BRS_NOTIFY_INFO trade_info;
			memset(&trade_info, 0, sizeof(trade_info));
			trade_info.buyer = htonl(buy_id);
			trade_info.seller = htonl(sell_id);
			trade_info.quantity = htonl(quant);
			trade_info.price = htonl(trade_price);
			trader_broadcast_packet(&trade_hdr, &trade_info);

			if(buys_completed)
			{
				trader_unref(buyer, " is freed");
				free(buy);
			}

			if(sells_completed)
			{
				trader_unref(seller, " is freed");
				free(sell);
			}
			pthread_mutex_lock(&xchg->mutex);
		}

		pthread_mutex_unlock(&xchg->mutex);
	}
	return NULL;
}

orderid_t exchange_post_buy(EXCHANGE *xchg, TRADER *trader, quantity_t quantity, funds_t price)
{
	if(xchg == NULL || trader == NULL || quantity == 0)
	{
		return 0;
	}

	pthread_mutex_lock(&xchg->mutex);
	orderid_t order_id = xchg->next_id++;
	pthread_mutex_unlock(&xchg->mutex);

	funds_t max_cost = quantity * price;

	ACCOUNT *acc  =trader_get_account(trader);
	if(account_decrease_balance(acc, max_cost) < 0)
	{
		debug("Insufficient funds to post this buy order");
		return 0;
	}

	ORDER *order = malloc(sizeof(ORDER));
	if(order == NULL)
	{
		account_increase_balance(acc, max_cost);
		error("Failed to alloc buy order");
		return 0;
	}

	order->id = order_id;
	order->trader = trader_ref(trader, " places a new order");
	order->type = ORDER_BUY;
	order->quantity = quantity;
	order->price = price;
	order->next = NULL;
	order->prev = NULL;

	debug("Trader %p posting buy order %u of quantity %u at max price %u in exchange %p", trader, order->id, quantity, price, xchg);

	pthread_mutex_lock(&xchg->mutex);

	if(xchg->buy_orders == NULL || xchg->buy_orders->price < price)
	{
		order->next = xchg->buy_orders;
		if(xchg->buy_orders != NULL)
		{
			xchg->buy_orders->prev = order;
		}
		xchg->buy_orders = order;
	}
	else
	{
		ORDER *curr = xchg->buy_orders;
		while(curr->next != NULL && curr->next->price >= price)
		{
			curr = curr->next;
		}
		order->next = curr->next;
		order->prev = curr;
		if(curr->next != NULL)
		{
			curr->next->prev = order;
		}
		curr->next = order;
	}
	pthread_mutex_unlock(&xchg->mutex);

	BRS_PACKET_HEADER hdr;
	memset(&hdr, 0, sizeof(hdr));
	hdr.type = BRS_POSTED_PKT;
	hdr.size = htons(sizeof(BRS_NOTIFY_INFO));

	BRS_NOTIFY_INFO info;
	memset(&info, 0, sizeof(info));
	info.buyer = htonl(order_id);
	info.seller = 0;
	info.quantity = htonl(quantity);
	info.price = htonl(price);

	trader_broadcast_packet(&hdr, &info);
	sem_post(&xchg->sem);
	return order_id;
}


orderid_t exchange_post_sell(EXCHANGE *xchg, TRADER *trader, quantity_t quantity, funds_t price)
{
	if(xchg == NULL || trader == NULL || quantity == 0)
	{
		return 0;
	}

	pthread_mutex_lock(&xchg->mutex);
	orderid_t order_id = xchg->next_id++;
	pthread_mutex_unlock(&xchg->mutex);

	ACCOUNT *acc = trader_get_account(trader);
	if(account_decrease_inventory(acc, quantity) < 0)
	{
		debug("Insufficient inventory for sell order");
		return 0;
	}

	ORDER *order = malloc(sizeof(ORDER));
	if(order == NULL)
	{
		account_increase_inventory(acc, quantity);
		error("failed to alloc for sell order");
		return 0;
	}

	order->id = order_id;
	order->type = ORDER_SELL;
	order->trader = trader_ref(trader, " places a new order");
	order->quantity = quantity;
	order->price = price;
	order->next = NULL;
	order->prev = NULL;

	debug("Trader %p posting sell order %u of quantity %u at max price %u in exchange %p", trader, order->id, quantity, price, xchg);


	if(xchg->sell_orders == NULL || xchg->sell_orders->price > price)
	{
		order->next = xchg->sell_orders;
		if(xchg->sell_orders != NULL)
		{
			xchg->sell_orders->prev = order;
		}
		xchg->sell_orders = order;
	}
	else
	{
		ORDER *curr = xchg->sell_orders;
		while(curr->next != NULL && curr->next->price <= price)
		{
			curr = curr->next;
		}
		order->next = curr->next;
		order->prev = curr;
		if(curr->next != NULL)
		{
			curr->next->prev = order;
		}
		curr->next = order;
	}
	pthread_mutex_unlock(&xchg->mutex);

	BRS_PACKET_HEADER hdr;
	memset(&hdr, 0, sizeof(hdr));
	hdr.type = BRS_POSTED_PKT;
	hdr.size = htons(sizeof(BRS_NOTIFY_INFO));

	BRS_NOTIFY_INFO info;
	memset(&info, 0, sizeof(info));
	info.buyer = 0;
	info.seller = htonl(order_id);
	info.quantity = htonl(quantity);
	info.price = htonl(price);

	trader_broadcast_packet(&hdr, &info);
	sem_post(&xchg->sem);
	return order_id;
}


int exchange_cancel(EXCHANGE *xchg, TRADER *trader, orderid_t order, quantity_t *quantity)
{
	if(xchg == NULL || trader == NULL)
	{
		return -1;
	}

	pthread_mutex_lock(&xchg->mutex);

	ORDER *ord = NULL;
	ORDER **head = NULL;

	ORDER *curr = xchg->buy_orders;
	while(curr != NULL)
	{
		if(curr->id == order)
		{
			ord = curr;
			head = &xchg->buy_orders;
			break;
		}
		curr = curr->next;
	}

	if(ord == NULL)
	{
		curr = xchg->sell_orders;
		while(curr != NULL)
		{
			if(curr->id == order)
			{
				ord = curr;
				head = &xchg->sell_orders;
				break;
			}
			curr = curr->next;
		}
	}

	if(ord == NULL)
	{
		debug("Order %u not found for cancel", order);
		pthread_mutex_unlock(&xchg->mutex);
		return -1;
	}

	if (ord->trader != trader)
	{
		debug("Order %u doe snot belogn to logged in trader", order);
		pthread_mutex_unlock(&xchg->mutex);
		return -1;
	}

	if(ord->prev == NULL)
	{
		*head = ord->next;
		if(ord->next != NULL)
		{
			ord->next->prev = NULL;
		}
	}
	else
	{
		ord->prev->next = ord->next;
		if(ord->next != NULL)
		{
			ord->next->prev = ord->prev;
		}
	}

	quantity_t num_canceled = ord->quantity;
	ORDER_TYPE ord_type = ord->type;
	funds_t ord_price = ord->price;
	debug("Canceled order %u type %d quantity %u price %u", order, ord_type, num_canceled, ord_price);

	pthread_mutex_unlock(&xchg->mutex);

	ACCOUNT *acc = trader_get_account(trader);
	if(ord_type == ORDER_BUY)
	{
		funds_t refund = num_canceled * ord_price;
		account_increase_balance(acc, refund);
	}
	else
	{
		account_increase_inventory(acc, num_canceled);
	}

	BRS_PACKET_HEADER hdr;
	memset(&hdr, 0, sizeof(hdr));
	hdr.type = BRS_CANCELED_PKT;
	hdr.size = htons(sizeof(BRS_NOTIFY_INFO));

	BRS_NOTIFY_INFO info;
	memset(&info, 0, sizeof(info));
	if(ord_type == ORDER_BUY)
	{
		info.buyer = htonl(order);
		info.seller = 0;
	}
	else
	{
		info.buyer = 0;
		info.seller = htonl(order);
	}
	info.quantity = htonl(num_canceled);
	info.price = htonl(ord_price);

	trader_broadcast_packet(&hdr, &info);

	trader_unref(ord->trader, "order being freed");
	free(ord);

	if (quantity != NULL)
	{
		*quantity = num_canceled;
	}
	return 0;
}
