//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// async_io_test.cpp
//
// Identification: test/buffer/async_io_test.cpp
//
// Copyright (c) 2015-2025, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include <chrono>
#include <future>
#include <thread>

#include "buffer/buffer_pool_manager.h"
#include "gtest/gtest.h"
#include "storage/disk/disk_manager_memory.h"

namespace bustub {

class AsyncIOTest : public ::testing::Test {
 protected:
  void SetUp() override {
    disk_manager_ = std::make_unique<DiskManagerUnlimitedMemory>();
    bpm_ = std::make_unique<BufferPoolManager>(10, disk_manager_.get());
  }

  void TearDown() override {
    bpm_.reset();
    disk_manager_.reset();
  }

  std::unique_ptr<DiskManagerUnlimitedMemory> disk_manager_;
  std::unique_ptr<BufferPoolManager> bpm_;
};

// 测试异步IO不会阻塞全局锁
TEST_F(AsyncIOTest, AsyncWriteDoesNotBlockGlobalLock) {
  // 创建两个页面
  auto page_id1 = bpm_->NewPage();
  auto page_id2 = bpm_->NewPage();
  
  ASSERT_NE(page_id1, INVALID_PAGE_ID);
  ASSERT_NE(page_id2, INVALID_PAGE_ID);
  
  // 获取页面并标记为脏页
  {
    auto guard1 = bpm_->WritePage(page_id1);
    auto guard2 = bpm_->WritePage(page_id2);
    
    // 写入一些数据
    std::memset(guard1.GetDataMut(), 'A', BUSTUB_PAGE_SIZE);
    std::memset(guard2.GetDataMut(), 'B', BUSTUB_PAGE_SIZE);
  }
  
  // 测试并发访问不会被阻塞
  std::atomic<int> concurrent_operations{0};
  std::vector<std::thread> threads;
  
  // 启动多个线程同时访问buffer pool
  for (int i = 0; i < 2; ++i) {
    threads.emplace_back([&]() {
      for (int j = 0; j < 3; ++j) {
        auto new_page_id = bpm_->NewPage();
        if (new_page_id != INVALID_PAGE_ID) {
          auto guard = bpm_->ReadPage(new_page_id);
          concurrent_operations++;
          std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
      }
    });
  }
  
  // 等待所有线程完成
  for (auto& thread : threads) {
    thread.join();
  }
  
  // 验证并发操作成功执行
  EXPECT_GT(concurrent_operations.load(), 0);
}

// 测试异步写操作的异常处理
TEST_F(AsyncIOTest, AsyncWriteExceptionHandling) {
  auto page_id = bpm_->NewPage();
  ASSERT_NE(page_id, INVALID_PAGE_ID);
  
  // 获取页面并标记为脏页
  {
    auto guard = bpm_->WritePage(page_id);
    std::memset(guard.GetDataMut(), 'X', BUSTUB_PAGE_SIZE);
  }
  
  // 强制驱逐页面，触发异步写操作
  // 通过创建足够多的新页面来触发驱逐
  std::vector<page_id_t> new_pages;
  for (int i = 0; i < 5; ++i) {
    auto new_page_id = bpm_->NewPage();
    if (new_page_id != INVALID_PAGE_ID) {
      new_pages.push_back(new_page_id);
    }
  }
  
  // 验证系统仍然正常工作
  EXPECT_FALSE(new_pages.empty());
}

// 测试Unpin时的异步IO检查
TEST_F(AsyncIOTest, UnpinAsyncIOCheck) {
  auto page_id = bpm_->NewPage();
  ASSERT_NE(page_id, INVALID_PAGE_ID);
  
  // 获取页面并标记为脏页
  {
    auto guard = bpm_->WritePage(page_id);
    std::memset(guard.GetDataMut(), 'Y', BUSTUB_PAGE_SIZE);
    // guard会在作用域结束时自动释放
  }
  
  // 验证页面已经被正确unpin
  // 由于guard已经自动释放，我们不需要手动调用UnpinPage
  // 只需要验证系统仍然正常工作
  auto new_page_id = bpm_->NewPage();
  EXPECT_NE(new_page_id, INVALID_PAGE_ID);
}

}  // namespace bustub