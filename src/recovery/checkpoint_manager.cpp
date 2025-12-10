//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// checkpoint_manager.cpp
//
// Identification: src/recovery/checkpoint_manager.cpp
//
// Copyright (c) 2015-2025, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//
#include "concurrency/transaction_manager.h"
#include "recovery/log_manager.h"
#include "recovery/checkpoint_manager.h"
#include "storage/page/page.h"

namespace bustub {

static std::unique_lock<std::shared_mutex> checkpoint_latch;
void CheckpointManager::BeginCheckpoint() {
  // Block all the transactions and ensure that both the WAL and all dirty buffer pool pages are persisted to disk,
  // creating a consistent checkpoint. Do NOT allow transactions to resume at the end of this method, resume them
  // in CheckpointManager::EndCheckpoint() instead. This is for grading purposes.
   checkpoint_latch = std::unique_lock(transaction_manager_->txn_map_mutex_);

   while(!transaction_manager_->running_txns_.current_reads_.empty()){
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        
   }
   std::vector<std::pair<txn_id_t, lsn_t>> active_txns;
   for (const auto &kv : transaction_manager_->txn_map_) {
     auto txn = kv.second;
     if (txn->GetTransactionState() == TransactionState::RUNNING) {
       active_txns.emplace_back(txn->GetTransactionId(), INVALID_LSN);
     }
   }
   std::vector<std::pair<page_id_t, lsn_t>> dirty_pages;
   {
     Page *pages = buffer_pool_manager_->GetPages();
     size_t pool_size = buffer_pool_manager_->GetPoolSize();
     for (size_t i = 0; i < pool_size; i++) {
       Page *page = &pages[i];
       page_id_t pid = page->GetPageId();
       if (pid != INVALID_PAGE_ID && page->IsDirty()) {
         dirty_pages.emplace_back(pid, page->GetLSN());
       }
     }
   }
   auto begin_lsn = log_manager_->AppendLogRecord(new LogRecord(active_txns, dirty_pages));
   last_begin_lsn_ = begin_lsn;
   while(log_manager_->GetPersistentLSN()<begin_lsn){
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
   }

   buffer_pool_manager_->FlushAllPages();
}

void CheckpointManager::EndCheckpoint() {
  // Allow transactions to resume, completing the checkpoint.
  auto end_lsn = log_manager_->AppendLogRecord(new LogRecord(last_begin_lsn_));
  while (log_manager_->GetPersistentLSN() < end_lsn) {
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
   checkpoint_latch.unlock();

} 
} // namespace bustub
