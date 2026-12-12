/*
The MIT License
Copyright (c) 2019 Lehrstuhl Informatik 11 - RWTH Aachen University
Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:
The above copyright notice and this permission notice shall be included in
all copies or substantial portions of the Software.
THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
THE SOFTWARE

This file is part of embeddedRTPS.

Author: i11 - Embedded Software, RWTH Aachen University
*/

#include "rtps/ThreadPool.h"

#include "lwip/tcpip.h"
#include "rtps/entities/Writer.h"
#include "rtps/utils/Log.h"
#include "rtps/utils/ThreadUtils.h"
#include "rtps/utils/udpUtils.h"

using rtps::ThreadPool;

#define THREAD_POOL_VERBOSE 0  // Keep hardware validation workflow output focused; enable only for low-level RTPS debugging.
#if THREAD_POOL_VERBOSE
#define THREAD_POOL_LOG(...) \
if (true) { \
  printf("[ThreadPool] "); \
  printf(__VA_ARGS__); \
  printf("\n"); \
}
#else
#define THREAD_POOL_LOG(...) //
#endif

ThreadPool::ThreadPool(receiveJumppad_fp receiveCallback, void *callee)
    : m_receiveJumppad(receiveCallback), m_callee(callee) {

  if (!m_queueOutgoing.init() || !m_queueRetry.init() ||
      !m_queueIncoming.init()) {
    return;
  }
  err_t inputErr = sys_sem_new(&m_readerNotificationSem, 0);
  err_t outputErr = sys_sem_new(&m_writerNotificationSem, 0);

  if (inputErr != ERR_OK || outputErr != ERR_OK) {
    THREAD_POOL_LOG("ThreadPool: Failed to create Semaphores.\n");
  }
}

ThreadPool::~ThreadPool() {
  if (m_running) {
    stopThreads();
    sys_msleep(500);
  }

  if (sys_sem_valid(&m_readerNotificationSem)) {
    sys_sem_free(&m_readerNotificationSem);
  }
  if (sys_sem_valid(&m_writerNotificationSem)) {
    sys_sem_free(&m_writerNotificationSem);
  }
}

bool ThreadPool::startThreads() {
  if (m_running) {
    return true;
  }
  if (!sys_sem_valid(&m_readerNotificationSem) ||
      !sys_sem_valid(&m_writerNotificationSem)) {
    return false;
  }

  m_running = true;
  bool allStarted = true;
  for (auto &thread : m_writers) {
    m_liveWorkers.fetch_add(1);
    thread = sys_thread_new("WriterThread", writerThreadFunction, this,
                            Config::THREAD_POOL_WRITER_STACKSIZE,
                            Config::THREAD_POOL_WRITER_PRIO);
    if (!threadCreated(thread)) {
      m_liveWorkers.fetch_sub(1);
      allStarted = false;
    }
  }

  for (auto &thread : m_readers) {
    m_liveWorkers.fetch_add(1);
    thread = sys_thread_new("ReaderThread", readerThreadFunction, this,
                            Config::THREAD_POOL_READER_STACKSIZE,
                            Config::THREAD_POOL_READER_PRIO);
    if (!threadCreated(thread)) {
      m_liveWorkers.fetch_sub(1);
      allStarted = false;
    }
  }
  if (!allStarted) {
    // Wake and end the workers that did start; the caller sees the failure.
    THREAD_POOL_LOG("Failed starting a worker thread\n");
    stopThreads();
  }
  return allStarted;
}

void ThreadPool::stopThreads() {
  m_running = false;
  // This should call all the semaphores for each thread once, so they don't
  // stuck before ended.
  for (auto &thread : m_writers) {
    sys_sem_signal(&m_writerNotificationSem);
    sys_msleep(10);
  }
  for (auto &thread : m_readers) {
    sys_sem_signal(&m_readerNotificationSem);
    sys_msleep(10);
  }
  // Wait until every started worker has left its loop, so a later
  // startThreads() cannot leave extra workers running. A worker that was busy
  // when the signals above were sent may be waiting again: keep waking them.
  while (m_liveWorkers.load() != 0) {
    sys_sem_signal(&m_writerNotificationSem);
    sys_sem_signal(&m_readerNotificationSem);
    sys_msleep(10);
  }
}

void ThreadPool::clearQueues() {
  m_queueOutgoing.clear();
  Writer *retry = nullptr;
  while (m_queueRetry.moveFirstInto(retry)) {
    if (retry != nullptr) {
      retry->clearRetryQueued();
    }
  }
  m_queueIncoming.clear();
  m_incomingDepth.store(0);
}

bool ThreadPool::addWorkload(Writer *workload) {
  bool res = m_queueOutgoing.moveElementIntoBuffer(std::move(workload));
  if (res) {
    sys_sem_signal(&m_writerNotificationSem);
  }

  return res;
}

bool ThreadPool::addRetryWorkload(Writer *workload) {
  if (workload == nullptr) {
    return false;
  }
  if (!workload->tryMarkRetryQueued()) {
    return true;
  }
  if (!m_queueRetry.moveElementIntoBuffer(std::move(workload))) {
    workload->clearRetryQueued();
    return false;
  }
  sys_sem_signal(&m_writerNotificationSem);
  return true;
}

bool ThreadPool::addNewPacket(PacketInfo &&packet) {
  bool res = m_queueIncoming.moveElementIntoBuffer(std::move(packet));
  if (res) {
    const uint32_t depth = m_incomingDepth.fetch_add(1) + 1;
    uint32_t max = m_rxStats.queueDepthMax.load(std::memory_order_relaxed);
    while (depth > max && !m_rxStats.queueDepthMax.compare_exchange_weak(
                              max, depth, std::memory_order_relaxed)) {
    }
    sys_sem_signal(&m_readerNotificationSem);
  }
  return res;
}

void ThreadPool::writerThreadFunction(void *arg) {
  auto pool = static_cast<ThreadPool *>(arg);
  if (pool == nullptr) {

    THREAD_POOL_LOG("nullptr passed to writer function\n");

    exitCurrentThread();
    return;
  }

  pool->doWriterWork();
  pool->m_liveWorkers.fetch_sub(1);
  exitCurrentThread();
}

void ThreadPool::doWriterWork() {
  while (m_running) {
    Writer *workload = nullptr;
    auto isWorkToDo = m_queueRetry.moveFirstInto(workload);
    if (isWorkToDo && workload != nullptr) {
      workload->clearRetryQueued();
    } else {
      isWorkToDo = m_queueOutgoing.moveFirstInto(workload);
    }
    if (!isWorkToDo) {
      sys_sem_wait(&m_writerNotificationSem);
      continue;
    }

    workload->progress();
  }
}

void ThreadPool::readCallback(void *args, udp_pcb *target, pbuf *pbuf,
                              const ip_addr_t * /*addr*/, Ip4Port_t port) {
  if (args == nullptr || target == nullptr || pbuf == nullptr) {
    if (pbuf != nullptr) {
      pbuf_free(pbuf);
    }
    return;
  }
  auto &pool = *static_cast<ThreadPool *>(args);

  PacketInfo packet;

  // TODO This is a workaround for chained pbufs caused by hardware limitations,
  // not a general fix
  if (pbuf->next != nullptr) {
    THREAD_POOL_LOG("Handling chained pbuf, tot_len=%d", pbuf->tot_len);
    pool.m_rxStats.chainedPbufs.fetch_add(1, std::memory_order_relaxed);  // Track chained pbuf occurrences
    struct pbuf *linear = pbuf_alloc(PBUF_RAW, pbuf->tot_len, PBUF_RAM);
    if (linear == nullptr || linear->next != nullptr ||
        pbuf_copy(linear, pbuf) != ERR_OK) {
      if (linear != nullptr) {
        pbuf_free(linear);
      }
      pbuf_free(pbuf);
      pool.m_rxStats.packetsDropped.fetch_add(1, std::memory_order_relaxed);
      THREAD_POOL_LOG("ThreadPool: failed to linearize chained pbuf");
      return;
    }
    pbuf_free(pbuf);
    pbuf = linear;
  }

  packet.destAddr = {0}; // not relevant
  packet.destPort = target->local_port;
  packet.srcPort = port;
  packet.buffer = PBufWrapper{pbuf};

  THREAD_POOL_LOG("Received packet: srcPort=%d, destPort=%d, len=%d", port, target->local_port, pbuf->tot_len);

  if (!pool.addNewPacket(std::move(packet))) {
    THREAD_POOL_LOG("ThreadPool: dropped packet (queue full)");
    pool.m_rxStats.packetsDropped.fetch_add(1, std::memory_order_relaxed);
  } else {
    THREAD_POOL_LOG("Packet added to queue successfully");
    pool.m_rxStats.packetsReceived.fetch_add(1, std::memory_order_relaxed);
  }
}

void ThreadPool::readerThreadFunction(void *arg) {
  auto pool = static_cast<ThreadPool *>(arg);
  if (pool == nullptr) {

    THREAD_POOL_LOG("nullptr passed to reader function\n");

    exitCurrentThread();
    return;
  }
  pool->doReaderWork();
  pool->m_liveWorkers.fetch_sub(1);
  exitCurrentThread();
}

void ThreadPool::doReaderWork() {
  THREAD_POOL_LOG("ReaderThread started");

  while (m_running) {
    PacketInfo packet;
    auto isWorkToDo = m_queueIncoming.moveFirstInto(packet);
    if (!isWorkToDo) {
      THREAD_POOL_LOG("ReaderThread waiting for packet...");
      sys_sem_wait(&m_readerNotificationSem);
      THREAD_POOL_LOG("ReaderThread woke up");
      continue;
    }
    m_incomingDepth.fetch_sub(1);

    THREAD_POOL_LOG("ReaderThread processing packet from port %d", packet.srcPort);
    m_receiveJumppad(m_callee, const_cast<const PacketInfo &>(packet));
    THREAD_POOL_LOG("ReaderThread finished processing packet");
  }

  THREAD_POOL_LOG("ReaderThread exiting");
}

ThreadPool::RxStats ThreadPool::getRxStats() const {
  RxStats snapshot;
  snapshot.packetsReceived =
      m_rxStats.packetsReceived.load(std::memory_order_relaxed);
  snapshot.packetsDropped =
      m_rxStats.packetsDropped.load(std::memory_order_relaxed);
  snapshot.queueDepthMax =
      m_rxStats.queueDepthMax.load(std::memory_order_relaxed);
  snapshot.chainedPbufs = m_rxStats.chainedPbufs.load(std::memory_order_relaxed);
  return snapshot;
}

void ThreadPool::resetRxStats() {
  m_rxStats.packetsReceived.store(0, std::memory_order_relaxed);
  m_rxStats.packetsDropped.store(0, std::memory_order_relaxed);
  m_rxStats.queueDepthMax.store(0, std::memory_order_relaxed);
  m_rxStats.chainedPbufs.store(0, std::memory_order_relaxed);
}

void ThreadPool::printRxStats() const {
  const RxStats stats = getRxStats();
  uint32_t total = stats.packetsReceived + stats.packetsDropped;
  float dropRate = total > 0 ? (100.0f * stats.packetsDropped / total) : 0.0f;

  printf("\n[ThreadPool RxStats]\n");
  printf("  Packets Received: %lu\n", (unsigned long)stats.packetsReceived);
  printf("  Packets Dropped:  %lu (%.2f%%)\n", (unsigned long)stats.packetsDropped,
         (double)dropRate);
  printf("  Chained pbufs:    %lu\n", (unsigned long)stats.chainedPbufs);
  printf("  Queue Depth Max:  %lu\n", (unsigned long)stats.queueDepthMax);
  printf("\n");
}

#undef THREAD_POOL_VERBOSE
