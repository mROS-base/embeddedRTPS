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

#ifndef RTPS_STATELESSREADER_H
#define RTPS_STATELESSREADER_H

#include "rtps/entities/Reader.h"
#include "rtps/entities/ReaderSequence.h"
#include "rtps/utils/Lock.h"

namespace rtps {
class StatelessReader final : public Reader {
public:
  void init(const TopicData &attributes);
  // Undo a successful init(): stop the background task and free the mutexes.
  // Only for an endpoint that was never handed out (see Domain).
  void releaseResources();
  void newChange(const ReaderCacheChange &cacheChange) override;
  void registerCallback(ddsReaderCallback_fp cb, void *callee) override;
  void registerPayloadValidator(
      ddsReaderPayloadValidator_fp validator, void *callee) override;
  bool onNewHeartbeat(const SubmessageHeartbeat &msg,
                      const GuidPrefix_t &remotePrefix) override;
  bool addNewMatchedWriter(const WriterProxy &newProxy) override;
  bool knowWriterId(const Guid_t &guid) override;
  uint32_t getNumMatchedWriters() override;
  uint32_t getReceivedCount() const override {
    Lock lock{m_mutex};
    return m_receivedCount;
  }
  uint32_t getAcceptedBeforeMatchCount() const override {
    Lock lock{m_mutex};
    return m_acceptedBeforeMatchCount;
  }
  uint32_t getOutOfOrderDropCount() const override {
    Lock lock{m_mutex};
    return m_outOfOrderDropCount;
  }
  uint32_t getUnmatchedWriterDropCount() const override {
    Lock lock{m_mutex};
    return m_unmatchedWriterDropCount;
  }
  uint32_t getUnsupportedPayloadDropCount() const override {
    Lock lock{m_mutex};
    return m_unsupportedPayloadDropCount;
  }
  void removeWriter(const Guid_t &guid) override;
  void removeWriterOfParticipant(const GuidPrefix_t &guidPrefix) override;

private:
  mutable sys_mutex_t m_mutex;
  ddsReaderCallback_fp m_callback = nullptr;
  void *m_callee = nullptr;
  ddsReaderPayloadValidator_fp m_payloadValidator = nullptr;
  void *m_payloadValidatorCallee = nullptr;
  uint32_t m_receivedCount = 0;
  uint32_t m_acceptedBeforeMatchCount = 0;
  uint32_t m_outOfOrderDropCount = 0;
  uint32_t m_unmatchedWriterDropCount = 0;
  uint32_t m_unsupportedPayloadDropCount = 0;
};

} // namespace rtps

#endif // RTPS_STATELESSREADER_H
