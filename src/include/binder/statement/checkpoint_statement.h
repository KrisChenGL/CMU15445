//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// checkpoint_statement.h
//
// Identification: src/include/binder/statement/checkpoint_statement.h
//
// Copyright (c) 2015-2025, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#pragma once

#include <string>

#include "binder/bound_statement.h"
#include "common/enums/statement_type.h"

namespace bustub {

class CheckpointStatement : public BoundStatement {
 public:
  explicit CheckpointStatement(bool force)
      : BoundStatement(StatementType::CHECKPOINT_STATEMENT), force_(force) {}

  bool force_;

  auto ToString() const -> std::string override {
    return std::string("BoundCheckpoint { force=") + (force_ ? "true" : "false") + " }";
  }
};

}  // namespace bustub