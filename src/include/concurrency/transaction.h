//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// transaction.h
//
// Identification: src/include/concurrency/transaction.h
//
// Copyright (c) 2015-2025, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#pragma once

#include <fmt/format.h>
#include <atomic>
#include <bitset>
#include <cstddef>
#include <deque>
#include <limits>
#include <list>
#include <memory>
#include <mutex>  // NOLINT
#include <string>
#include <thread>  // NOLINT
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/config.h"
#include "common/logger.h"
#include "execution/expressions/abstract_expression.h"
#include "storage/page/page.h"
#include "storage/table/tuple.h"

namespace bustub {

class TransactionManager;

/**
 * Transaction State.
 */
enum class TransactionState { RUNNING = 0, TAINTED, COMMITTED = 100, ABORTED ,SHRINKING, GROWING};

/**
 * Transaction isolation level. READ_UNCOMMITTED will NOT be used in project 3/4 as of Fall 2023.
 */
enum class IsolationLevel { READ_UNCOMMITTED, SNAPSHOT_ISOLATION, SERIALIZABLE };

class TableHeap;
class Catalog;
using table_oid_t = uint32_t;
using index_oid_t = uint32_t;

/** Represents a link to a previous version of this tuple */
struct UndoLink {
  /* Previous version can be found in which txn */
  txn_id_t prev_txn_{INVALID_TXN_ID};
  /* The log index of the previous version in `prev_txn_` */
  int prev_log_idx_{0};

  friend auto operator==(const UndoLink &a, const UndoLink &b) {
    return a.prev_txn_ == b.prev_txn_ && a.prev_log_idx_ == b.prev_log_idx_;
  }

  friend auto operator!=(const UndoLink &a, const UndoLink &b) { return !(a == b); }

  /* Checks if the undo link points to something. */
  auto IsValid() const -> bool { return prev_txn_ != INVALID_TXN_ID; }
};

struct UndoLog {
  /* Whether this log is a deletion marker */
  bool is_deleted_;
  /* The fields modified by this undo log */
  std::vector<bool> modified_fields_;
  /* The modified fields */
  Tuple tuple_;
  /* Timestamp of this undo log */
  timestamp_t ts_{INVALID_TS};
  /* Undo log prev version */
  UndoLink prev_version_{};
};

/**
 * Transaction tracks information related to a transaction.
 */
class Transaction {
 public:
  explicit Transaction(txn_id_t txn_id, IsolationLevel isolation_level = IsolationLevel::SNAPSHOT_ISOLATION)
      : isolation_level_(isolation_level), thread_id_(std::this_thread::get_id()), txn_id_(txn_id) {}

  ~Transaction() = default;

  DISALLOW_COPY(Transaction);

  /** @return the id of the thread running the transaction */
  inline auto GetThreadId() const -> std::thread::id { return thread_id_; }

  /** @return the id of this transaction */
  inline auto GetTransactionId() const -> txn_id_t { return txn_id_; }

  /** @return the id of this transaction, stripping the highest bit. NEVER use/store this value unless for debugging. */
  inline auto GetTransactionIdHumanReadable() const -> txn_id_t { return txn_id_ ^ TXN_START_ID; }

  /** @return the temporary timestamp of this transaction */
  inline auto GetTransactionTempTs() const -> timestamp_t { return txn_id_; }

  /** @return the isolation level of this transaction */
  inline auto GetIsolationLevel() const -> IsolationLevel { return isolation_level_; }

  /** @return the transaction state */
  inline auto GetTransactionState() const -> TransactionState { return state_; }

  /** @return the read ts */
  inline auto GetReadTs() const -> timestamp_t { return read_ts_; }

  /** @return the commit ts */
  inline auto GetCommitTs() const -> timestamp_t { return commit_ts_; }

  /** Modify an existing undo log. */
  inline auto ModifyUndoLog(int log_idx, UndoLog new_log) {
    std::scoped_lock<std::mutex> lck(latch_);
    undo_logs_[log_idx] = std::move(new_log);
  }

  /** @return the index of the undo log in this transaction */
  inline auto AppendUndoLog(UndoLog log) -> UndoLink {
    std::scoped_lock<std::mutex> lck(latch_);
    undo_logs_.emplace_back(std::move(log));
    return {txn_id_, static_cast<int>(undo_logs_.size() - 1)};
  }

  inline auto AppendWriteSet(table_oid_t t, RID rid) {
    std::scoped_lock<std::mutex> lck(latch_);
    write_set_[t].insert(rid);
  }

  inline auto GetWriteSets() -> const std::unordered_map<table_oid_t, std::unordered_set<RID>> & { return write_set_; }

  inline auto AppendScanPredicate(table_oid_t t, const AbstractExpressionRef &predicate) {
    std::scoped_lock<std::mutex> lck(latch_);
    scan_predicates_[t].emplace_back(predicate);
  }

  inline auto GetScanPredicates() -> const std::unordered_map<table_oid_t, std::vector<AbstractExpressionRef>> & {
    return scan_predicates_;
  }

  inline auto GetUndoLog(size_t log_id) -> UndoLog {
    std::scoped_lock<std::mutex> lck(latch_);
    return undo_logs_[log_id];
  }

  inline auto GetUndoLogNum() -> size_t {
    std::scoped_lock<std::mutex> lck(latch_);
    return undo_logs_.size();
  }

  /** Use this function in leaderboard benchmarks for online garbage collection. For stop-the-world GC, simply remove
   * the txn from the txn_map. */
  inline auto ClearUndoLog() -> void {
    std::scoped_lock<std::mutex> lck(latch_);
    undo_logs_.clear();
  }

  void SetTainted();

  /** @return the transaction state */
  inline auto GetState() const -> TransactionState { return state_; }

  // Lock-related methods for P4
  /** @return shared table lock set */
  inline auto GetSharedTableLockSet() -> std::shared_ptr<std::unordered_set<table_oid_t>> { return s_table_lock_set_; }

  /** @return exclusive table lock set */
  inline auto GetExclusiveTableLockSet() -> std::shared_ptr<std::unordered_set<table_oid_t>> { return x_table_lock_set_; }

  /** @return intention shared table lock set */
  inline auto GetIntentionSharedTableLockSet() -> std::shared_ptr<std::unordered_set<table_oid_t>> { return is_table_lock_set_; }

  /** @return intention exclusive table lock set */
  inline auto GetIntentionExclusiveTableLockSet() -> std::shared_ptr<std::unordered_set<table_oid_t>> { return ix_table_lock_set_; }

  /** @return shared intention exclusive table lock set */
  inline auto GetSharedIntentionExclusiveTableLockSet() -> std::shared_ptr<std::unordered_set<table_oid_t>> { return six_table_lock_set_; }

  /** @return shared row lock set */
  inline auto GetSharedRowLockSet() -> std::shared_ptr<std::unordered_map<table_oid_t, std::unordered_set<RID>>> { return s_row_lock_set_; }

  /** @return exclusive row lock set */
  inline auto GetExclusiveRowLockSet() -> std::shared_ptr<std::unordered_map<table_oid_t, std::unordered_set<RID>>> { return x_row_lock_set_; }

  /** Check if a row is shared locked */
  inline auto IsRowSharedLocked(table_oid_t oid, const RID &rid) -> bool {
    auto it = s_row_lock_set_->find(oid);
    if (it != s_row_lock_set_->end()) {
      return it->second.find(rid) != it->second.end();
    }
    return false;
  }

  /** Check if a row is exclusive locked */
  inline auto IsRowExclusiveLocked(table_oid_t oid, const RID &rid) -> bool {
    auto it = x_row_lock_set_->find(oid);
    if (it != x_row_lock_set_->end()) {
      return it->second.find(rid) != it->second.end();
    }
    return false;
  }

  /** Check if a table is shared locked */
  inline auto IsTableSharedLocked(table_oid_t oid) -> bool {
    return s_table_lock_set_->find(oid) != s_table_lock_set_->end();
  }

  /** Check if a table is exclusive locked */
  inline auto IsTableExclusiveLocked(table_oid_t oid) -> bool {
    return x_table_lock_set_->find(oid) != x_table_lock_set_->end();
  }

 private:
  friend class TransactionManager;

  // The below fields should be ONLY changed by txn manager (with the txn manager lock held).

  /** The state of this transaction. */
  std::atomic<TransactionState> state_{TransactionState::RUNNING};

  /** The read ts */
  std::atomic<timestamp_t> read_ts_{0};

  /** The commit ts */
  std::atomic<timestamp_t> commit_ts_{INVALID_TS};

  /** The latch for this transaction for accessing txn-level undo logs, protecting all fields below. */
  std::mutex latch_;

  /**
   * @brief Store undo logs. Other undo logs / table heap will store (txn_id, index) pairs, and therefore
   * you should only append to this vector or update things in-place without removing anything.
   */
  std::vector<UndoLog> undo_logs_;

  /** stores the RID of write tuples */
  std::unordered_map<table_oid_t, std::unordered_set<RID>> write_set_;
  /** store all scan predicates */
  std::unordered_map<table_oid_t, std::vector<AbstractExpressionRef>> scan_predicates_;

  // Lock sets for P4
  /** Shared table lock set */
  std::shared_ptr<std::unordered_set<table_oid_t>> s_table_lock_set_{std::make_shared<std::unordered_set<table_oid_t>>()};
  /** Exclusive table lock set */
  std::shared_ptr<std::unordered_set<table_oid_t>> x_table_lock_set_{std::make_shared<std::unordered_set<table_oid_t>>()};
  /** Intention shared table lock set */
  std::shared_ptr<std::unordered_set<table_oid_t>> is_table_lock_set_{std::make_shared<std::unordered_set<table_oid_t>>()};
  /** Intention exclusive table lock set */
  std::shared_ptr<std::unordered_set<table_oid_t>> ix_table_lock_set_{std::make_shared<std::unordered_set<table_oid_t>>()};
  /** Shared intention exclusive table lock set */
  std::shared_ptr<std::unordered_set<table_oid_t>> six_table_lock_set_{std::make_shared<std::unordered_set<table_oid_t>>()};
  /** Shared row lock set */
  std::shared_ptr<std::unordered_map<table_oid_t, std::unordered_set<RID>>> s_row_lock_set_{std::make_shared<std::unordered_map<table_oid_t, std::unordered_set<RID>>>()};
  /** Exclusive row lock set */
  std::shared_ptr<std::unordered_map<table_oid_t, std::unordered_set<RID>>> x_row_lock_set_{std::make_shared<std::unordered_map<table_oid_t, std::unordered_set<RID>>>()};

  // The below fields are set when a txn is created and will NEVER be changed.

  /** The isolation level of the transaction. */
  const IsolationLevel isolation_level_;

  /** The thread ID which the txn starts from.  */
  const std::thread::id thread_id_;

  /** The ID of this transaction. */
  const txn_id_t txn_id_;
};

}  // namespace bustub

template <>
struct fmt::formatter<bustub::IsolationLevel> : formatter<std::string_view> {
  // parse is inherited from formatter<string_view>.
  template <typename FormatContext>
  auto format(bustub::IsolationLevel x, FormatContext &ctx) const {
    using bustub::IsolationLevel;
    string_view name = "unknown";
    switch (x) {
      case IsolationLevel::READ_UNCOMMITTED:
        name = "READ_UNCOMMITTED";
        break;
      case IsolationLevel::SNAPSHOT_ISOLATION:
        name = "SNAPSHOT_ISOLATION";
        break;
      case IsolationLevel::SERIALIZABLE:
        name = "SERIALIZABLE";
        break;
    }
    return formatter<string_view>::format(name, ctx);
  }
};

template <>
struct fmt::formatter<bustub::TransactionState> : formatter<std::string_view> {
  // parse is inherited from formatter<string_view>.
  template <typename FormatContext>
  auto format(bustub::TransactionState x, FormatContext &ctx) const {
    using bustub::TransactionState;
    string_view name = "unknown";
    switch (x) {
      case TransactionState::RUNNING:
        name = "RUNNING";
        break;
      case TransactionState::ABORTED:
        name = "ABORTED";
        break;
      case TransactionState::COMMITTED:
        name = "COMMITTED";
        break;
      case TransactionState::TAINTED:
        name = "TAINTED";
        break;
      case TransactionState::SHRINKING:
        name = "SHRINKING";
        break;
      case TransactionState::GROWING:
        name = "GROWING";
        break;
    }
    return formatter<string_view>::format(name, ctx);
  }
};
