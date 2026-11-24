#pragma once

#include <Arduino.h>
#include <Wire.h>

#include "clock/Si5351Profile.h"

class Si5351 {
 public:
  bool begin(TwoWire& bus, uint8_t sda, uint8_t scl);
  bool configure32k();
  bool setEnabled(bool enabled);
  bool verifyConfig();
  bool configured() const { return configured_; }
  bool enabled() const { return enabled_; }
  float configuredHz() const { return Si5351Profile::configuredHz(); }
  const char* lastError() const { return error_; }

 private:
  bool probe();
  bool writeRegister(uint8_t reg, uint8_t value);
  bool writeRegisters(uint8_t reg, const uint8_t* values, size_t length);
  bool readRegister(uint8_t reg, uint8_t& value);
  static uint8_t dividerBytes(const Si5351Profile::Divider& divider,
                              uint8_t* bytes, uint8_t base);

  TwoWire* bus_ = nullptr;
  bool configured_ = false;
  bool enabled_ = false;
  const char* error_ = "not_started";
};