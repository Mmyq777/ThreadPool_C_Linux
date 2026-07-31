#pragma once
#include"ThreadPool.h"
#include<pthread.h>
#include<stdlib.h>
#include<stdio.h>
#include<string.h>
#include<unistd.h>
const int NUMBER = 2; //每次增加或销毁的线程个数	
//任务结构体
typedef struct Task
{
	void(*function)(void* arg); //任务函数指针
	void* arg; //任务参数
}Task;
//线程池结构体
struct ThreadPool
{
	//任务队列
	Task* taskQ;
	int queueSize; //当前任务个数
	int queueCapacity; //任务队列容量queueCapacity
	int queueFront; //队头下标  取数据
	int queueRear; //队尾下标   放数据

	//管理者线程
	pthread_t managerID; //管理者线程ID
	//工作线程
	pthread_t* threadIDs; //工作线程ID数组

	int minNum; //最小线程数
	int maxNum; //最大线程数
	int busyNum; //忙线程个数
	int liveNum; //存活线程个数  活着不一定忙（干活）
	int exitNum; //要销毁的线程个数
	pthread_mutex_t mutexPool; //锁整个线程池
	pthread_mutex_t mutexBusy; //锁busyNum

	int shutdown; //线程池是否关闭 1为关闭 0为不关闭
	pthread_cond_t notFull; //任务队列不满
	pthread_cond_t notEmpty; //任务队列不空
};
ThreadPool* threadPoolCreate(int min, int max, int queueSize)
{
	ThreadPool* pool = (ThreadPool*)malloc(sizeof(ThreadPool));
	do
	{
		if (pool == NULL)
		{
			printf("创建线程池失败");
			break;
		}

		//初始化线程池
		//初始化工作线程
		pool->threadIDs = (pthread_t*)malloc(sizeof(pthread_t) * max);
		if (pool->threadIDs == NULL)
		{
			printf("初始化工作线程失败\n");
			break;
		}
		memset(pool->threadIDs, 0, sizeof(pthread_t) * max);
		pool->minNum = min;
		pool->maxNum = max;
		pool->busyNum = 0;
		pool->liveNum = min;
		pool->exitNum = 0;

		//初始化锁和条件变量
		if (pthread_mutex_init(&pool->mutexBusy, NULL) != 0 ||
			pthread_mutex_init(&pool->mutexPool, NULL) != 0 ||
			pthread_cond_init(&pool->notEmpty, NULL) != 0 ||
			pthread_cond_init(&pool->notFull, NULL) != 0)
		{
			printf("锁或条件变量初始化失败\n");
			break;
		}

		//初始化任务队列
		pool->taskQ = (Task*)malloc(sizeof(Task) * queueSize);
		pool->queueCapacity = queueSize;
		pool->queueSize = 0;
		pool->queueFront = 0;
		pool->queueRear = 0;

		pool->shutdown = 0;

		//创建线程
		pthread_create(&pool->managerID, NULL, manager, pool);
		for (int i = 0; i < min; i++)
		{
			pthread_create(&pool->threadIDs[i], NULL, worker, pool);
			//因为调用的worker函数需要传入线程池参数taskQ，所以传入pool
		}
		return pool;
	} while (0);
	//如果创建线程池失败，释放pool,threadIDs,taskQ
	if (pool && pool->threadIDs) free(pool->threadIDs);
	if (pool && pool->taskQ) free(pool->taskQ);
	if (pool) free(pool);
	
	return NULL;
}
int threadPoolDestroy(ThreadPool* pool)
{
	if (pool == NULL)
	{
		return -1;
	}
	//关闭线程池
	pool->shutdown = 1;
	//阻塞回收管理者线程 
	pthread_join(pool->managerID, NULL);
	//唤醒阻塞的消费者线程
	for (int i = 0; i < pool->liveNum; i++)
	{
		pthread_cond_broadcast(&pool->notEmpty);
	}
	//释放堆内存
	if (pool->taskQ)
	{
		free(pool->taskQ);
	}
	if (pool->threadIDs)
	{
		free(pool->threadIDs);
	}
	pthread_mutex_destroy(&pool->mutexPool);
	pthread_cond_destroy(&pool->notEmpty);
	pthread_mutex_destroy(&pool->mutexBusy);
	pthread_cond_destroy(&pool->notFull);
	free(pool);
	pool = NULL;

	return 0;
}
void threadPoolAdd(ThreadPool* pool, void (*func)(void*), void* arg)
{
	pthread_mutex_lock(&pool->mutexPool);
	while (pool->queueCapacity == pool->queueSize && !pool->shutdown)
	{
		//队列已满，阻塞生产者线程
		pthread_cond_wait(&pool->notFull, &pool->mutexPool);

	}
	if (pool->shutdown)
	{
		pthread_mutex_unlock(&pool->mutexPool);
		return;
	}
	//添加任务到队尾
	pool->taskQ[pool->queueRear].function = func;
	pool->taskQ[pool->queueRear].arg = arg;
	pool->queueRear = (pool->queueRear + 1) % pool->queueCapacity;	//环形队列
	pool->queueSize++;

	pthread_cond_broadcast(&pool->notEmpty); //唤醒所有等待的线程
	pthread_mutex_unlock(&pool->mutexPool);
}
int threadPoolBusyNum(ThreadPool* pool)
{
	pthread_mutex_lock(&pool->mutexBusy);
	int busyNum = pool->busyNum;
	pthread_mutex_unlock(&pool->mutexBusy);
	return busyNum;
}
int threadPoolAliveNum(ThreadPool* pool)
{
	pthread_mutex_lock(&pool->mutexPool);
	int liveNum = pool->liveNum;	
	pthread_mutex_unlock(&pool->mutexPool);
	return liveNum;
}
void* worker(void* arg)
{
	ThreadPool* pool = (ThreadPool*)arg;
	while (1)
	{
		pthread_mutex_lock(&pool->mutexPool);
		//当前任务队列是否为空
		while (pool->queueSize == 0 && !pool->shutdown)
		{
			//如果任务队列为空，阻塞工作线程
			pthread_cond_wait(&pool->notEmpty, &pool->mutexPool);

			//判断是否需要销毁线程
			if (pool->exitNum > 0)
			{
				pool->exitNum--;
				if (pool->liveNum > pool->minNum)
				{
					pool->liveNum--;
					pthread_mutex_unlock(&pool->mutexPool);
					threadExit(pool); //销毁线程
				}
				
			}

		}
		if (pool->shutdown)
		{
			pthread_mutex_unlock(&pool->mutexPool);
			threadExit(pool);
		}
		//从任务队列中取出任务
		Task task;
		task.function = pool->taskQ[pool->queueFront].function;
		task.arg = pool->taskQ[pool->queueFront].arg;
		//更新任务队列，维护一个环形队列
		pool->queueFront = (pool->queueFront + 1) % pool->queueCapacity;
		pool->queueSize--;
		pthread_cond_signal(&pool->notFull); //唤醒生产者线程
		pthread_mutex_unlock(&pool->mutexPool);

		printf("线程%ld开始工作\n",pthread_self());
		pthread_mutex_lock(&pool->mutexBusy);
		pool->busyNum++;
		pthread_mutex_unlock(&pool->mutexBusy);
		
		task.function(task.arg); //执行任务
		free(task.arg);
		task.arg = NULL;
		printf("线程%ld结束工作\n",pthread_self());
		pthread_mutex_lock(&pool->mutexBusy);
		pool->busyNum--;
		pthread_mutex_unlock(&pool->mutexBusy);

	}
}

void* manager(void* arg)
{
	ThreadPool* pool = (ThreadPool*)arg;
	while (!pool->shutdown)
	{
		//每隔3秒检测一次
		sleep(3);
		//获取线程池中任务的数量和当前线程的数量，以便于调整线程数
		pthread_mutex_lock(&pool->mutexPool);
		int qunueSize = pool->queueSize; //任务个数	
		int liveNum = pool->liveNum; //存活线程数	
		pthread_mutex_unlock(&pool->mutexPool);

		pthread_mutex_lock(&pool->mutexBusy);
		int busyNum = pool->busyNum; //忙线程数	
		pthread_mutex_unlock(&pool->mutexBusy);
		
		//添加线程
		//任务个数>存活线程数 && 存活线程数<最大线程数	
		if (qunueSize > liveNum && liveNum < pool->maxNum)
		{
			pthread_mutex_lock(&pool->mutexPool);
			int counter = 0;
			for (int i = 0; i < pool->maxNum && counter < NUMBER && pool->liveNum <
				pool->maxNum; ++i)
			{
				if (pool->threadIDs[i] == 0)
				{
					pthread_create(&pool->threadIDs[i], NULL, worker, pool);
					counter++;
					pool->liveNum++;
				}
			}
			pthread_mutex_unlock(&pool->mutexPool);
		}
		//销毁线程
		//忙的线程x2 < 存活的线程数 && 存活的线程数 > 最小线程数
		if (busyNum * 2 < liveNum && liveNum > pool->minNum)
		{
			pthread_mutex_lock(&pool->mutexPool);
			pool->exitNum = NUMBER; //要销毁的线程个数
			pthread_mutex_unlock(&pool->mutexPool);
			for (int i = 0; i < NUMBER; i++)
			{
				pthread_cond_signal(&pool->notEmpty); //唤醒一个线程，让它自杀 
			}
		}
	}
	return NULL;
}

void threadExit(ThreadPool* pool)
{
	pthread_t tid = pthread_self();
	for (int i = 0; i < pool->maxNum; i++)
	{
		if (pool->threadIDs[i] == tid)
		{
			pool->threadIDs[i] = 0;
			printf("线程退出函数被调用，%ld线程退出\n", tid);
			break;
		}
	}
	pthread_exit(NULL);
}
