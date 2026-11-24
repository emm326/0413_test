#pragma once

#include <cstddef>
#include <cstdint>
#include <cstring>

// Minimal deterministic I2C device used by the host-side Si5351 regression.
class TwoWire {
 public:
  static constexpr size_t kRegisterCount = 256;
  static constexpr size_t kTransactionCapacity = 16;

  uint8_t registers[kRegisterCount] = {};
  int sda = -1;
  int scl = -1;
  uint32_t frequency = 0;
  uint8_t transactionAddress = 0;
  uint8_t transaction[kTransactionCapacity] = {};
  size_t transactionLength = 0;
  uint8_t pendingRegister = 0;
  uint8_t readValue = 0;
  size_t readAvailable = 0;

  void begin(int sdaPin, int sclPin, uint32_t busFrequency) {
    sda = sdaPin;
    scl = sclPin;
    frequency = busFrequency;
    readAvailable = 0;
  }

  void end() { readAvailable = 0; }

  void beginTransmission(uint8_t address) {
    transactionAddress = address;
    transactionLength = 0;
  }

  size_t write(uint8_t value) {
    if (transactionLength >= kTransactionCapacity) {
      return 0;
    }
    transaction[transactionLength++] = value;
    return 1;
  }

  uint8_t endTransmission(bool = true) {
    if (transactionAddress != 0x60 || transactionLength == 0) {
      transactionLength = 0;
      return 2;
    }
    if (transactionLength == 1) {
      pendingRegister = transaction[0];
    } else {
      pendingRegister = transaction[0];
      // Si5351 writes the register address followed by a variable-length
      // block. Store every payload byte so multi-register writes are visible
      // to the readback verification path.
      for (size_t i = 1; i < transactionLength; ++i) {
        const size_t target = static_cast<size_t>(pendingRegister) + i - 1;
        if (target < kRegisterCount) {
          registers[target] = transaction[i];
        }
      }
    }
    transactionLength = 0;
    return 0;
  }

  uint8_t requestFrom(uint8_t address, uint8_t quantity) {
    if (address != 0x60 || quantity == 0) {
      return 0;
    }
    readValue = registers[pendingRegister];
    readAvailable = quantity;
    return quantity;
  }

  int available() const { return static_cast<int>(readAvailable); }

  int read() {
    if (readAvailable == 0) {
      return -1;
    }
    --readAvailable;
    return readValue;
  }
};

extern TwoWire Wire;
