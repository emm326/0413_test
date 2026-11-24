#include "Si5351.h"

namespace {
constexpr uint8_t kAddress = 0x60;
constexpr uint8_t kOutputEnable = 3;
constexpr uint8_t kClockControlBase = 16;
constexpr uint8_t kPllBase = 26;
constexpr uint8_t kMultisynthBase = 42;
constexpr uint8_t kPllReset = 177;
constexpr uint8_t kCrystalLoad = 183;
}  // namespace

uint8_t Si5351::dividerBytes(const Si5351Profile::Divider& divider,
                             uint8_t* bytes, uint8_t) {
  bytes[0] = static_cast<uint8_t>((divider.p3 >> 8) & 0xFF);
  bytes[1] = static_cast<uint8_t>(divider.p3 & 0xFF);
  bytes[2] = static_cast<uint8_t>((divider.p1 >> 16) & 0x03);
  bytes[3] = static_cast<uint8_t>((divider.p1 >> 8) & 0xFF);
  bytes[4] = static_cast<uint8_t>(divider.p1 & 0xFF);
  bytes[5] = static_cast<uint8_t>(((divider.p3 >> 12) & 0xF0) |
                                 ((divider.p2 >> 16) & 0x0F));
  bytes[6] = static_cast<uint8_t>((divider.p2 >> 8) & 0xFF);
  bytes[7] = static_cast<uint8_t>(divider.p2 & 0xFF);
  return 8;
}

bool Si5351::begin(TwoWire& bus, uint8_t sda, uint8_t scl) {
  bus_ = &bus;
  configured_ = false;
  enabled_ = false;
  error_ = "not_started";
  bus_->begin(sda, scl, 100000UL);
  delay(5);
  if (!probe()) {
    error_ = "i2c";
    return false;
  }
  if (!configure32k()) {
    configured_ = false;
    enabled_ = false;
    return false;
  }
  return true;
}

bool Si5351::probe() {
  if (!bus_) {
    error_ = "no_bus";
    return false;
  }
  uint8_t ignored = 0;
  return readRegister(kCrystalLoad, ignored);
}

bool Si5351::writeRegister(uint8_t reg, uint8_t value) {
  if (!bus_) {
    error_ = "no_bus";
    return false;
  }
  bus_->beginTransmission(kAddress);
  bus_->write(reg);
  bus_->write(value);
  if (bus_->endTransmission() != 0) {
    error_ = "i2c_write";
    return false;
  }
  return true;
}

bool Si5351::writeRegisters(uint8_t reg, const uint8_t* values,
                            size_t length) {
  if (!bus_) {
    error_ = "no_bus";
    return false;
  }
  bus_->beginTransmission(kAddress);
  bus_->write(reg);
  for (size_t i = 0; i < length; ++i) {
    bus_->write(values[i]);
  }
  if (bus_->endTransmission() != 0) {
    error_ = "i2c_write";
    return false;
  }
  return true;
}

bool Si5351::readRegister(uint8_t reg, uint8_t& value) {
  if (!bus_) {
    error_ = "no_bus";
    return false;
  }
  bus_->beginTransmission(kAddress);
  bus_->write(reg);
  if (bus_->endTransmission(false) != 0) {
    error_ = "i2c_read_address";
    return false;
  }
  if (bus_->requestFrom(kAddress, uint8_t(1)) != 1 || bus_->available() < 1) {
    error_ = "i2c_read";
    return false;
  }
  value = static_cast<uint8_t>(bus_->read());
  return true;
}

bool Si5351::configure32k() {
  if (!bus_) {
    error_ = "no_bus";
    return false;
  }
  configured_ = false;
  enabled_ = false;

  bool ok = writeRegister(kOutputEnable, Si5351Profile::outputsDisabled);
  for (uint8_t channel = 0; channel < 8; ++channel) {
    ok = writeRegister(kClockControlBase + channel, 0x80) && ok;
  }
  ok = writeRegister(kCrystalLoad, Si5351Profile::crystalLoad10pF) && ok;
  // PLLA and PLLB use the 25 MHz crystal input.
  ok = writeRegister(15, 0x00) && ok;

  uint8_t pll[8] = {};
  dividerBytes(Si5351Profile::pllDivider(), pll, 0);
  ok = writeRegisters(kPllBase, pll, sizeof(pll)) && ok;
  ok = writeRegister(kPllReset, 0xA0) && ok;  // Reset PLLA and PLLB.
  delay(2);

  uint8_t multisynth[8] = {};
  dividerBytes(Si5351Profile::multisynthDivider(), multisynth, 0);
  // Register 44 contains P1[17:16] in bits 1:0 and R_DIV in bits 6:4.
  multisynth[2] = static_cast<uint8_t>(
      (multisynth[2] & 0x03) | (Si5351Profile::rDividerCode << 4));
  ok = writeRegisters(kMultisynthBase, multisynth, sizeof(multisynth)) && ok;

  // Fractional mode (bit 6 clear), PLLA source, 8 mA, powered up.
  ok = writeRegister(kClockControlBase, Si5351Profile::clk0Control) && ok;
  ok = writeRegister(kOutputEnable, Si5351Profile::outputsEnabled) && ok;
  if (!ok) {
    error_ = "config_write";
    return false;
  }
  delay(2);
  configured_ = true;
  enabled_ = true;
  if (!verifyConfig()) {
    configured_ = false;
    enabled_ = false;
    return false;
  }
  error_ = "none";
  return true;
}

bool Si5351::setEnabled(bool enabled) {
  if (!bus_) {
    error_ = "no_bus";
    return false;
  }
  if (enabled) {
    if (!configured_) {
      return configure32k();
    }
    if (!writeRegister(kClockControlBase, Si5351Profile::clk0Control) ||
        !writeRegister(kOutputEnable, Si5351Profile::outputsEnabled)) {
      enabled_ = false;
      return false;
    }
    delay(2);
    enabled_ = true;
    if (!verifyConfig()) {
      enabled_ = false;
      return false;
    }
    error_ = "none";
    return true;
  }

  const bool poweredDown =
      writeRegister(kClockControlBase, 0x80) &&
      writeRegister(kOutputEnable, Si5351Profile::outputsDisabled);
  enabled_ = false;
  if (!poweredDown) {
    return false;
  }
  error_ = "none";
  return true;
}

bool Si5351::verifyConfig() {
  if (!bus_ || !configured_) {
    error_ = "not_configured";
    return false;
  }
  uint8_t pll[8] = {};
  uint8_t expectedPll[8] = {};
  dividerBytes(Si5351Profile::pllDivider(), expectedPll, 0);
  for (uint8_t i = 0; i < sizeof(pll); ++i) {
    if (!readRegister(kPllBase + i, pll[i])) {
      return false;
    }
  }
  uint8_t ms[8] = {};
  uint8_t expectedMs[8] = {};
  dividerBytes(Si5351Profile::multisynthDivider(), expectedMs, 0);
  expectedMs[2] = static_cast<uint8_t>(
      (expectedMs[2] & 0x03) | (Si5351Profile::rDividerCode << 4));
  for (uint8_t i = 0; i < sizeof(ms); ++i) {
    if (!readRegister(kMultisynthBase + i, ms[i])) {
      return false;
    }
  }
  uint8_t clockControl = 0, outputEnable = 0;
  if (!readRegister(kClockControlBase, clockControl) ||
      !readRegister(kOutputEnable, outputEnable)) {
    return false;
  }
  if (memcmp(pll, expectedPll, sizeof(pll)) != 0 ||
      memcmp(ms, expectedMs, sizeof(ms)) != 0 ||
      clockControl != Si5351Profile::clk0Control ||
      outputEnable != Si5351Profile::outputsEnabled) {
    error_ = "config_mismatch";
    return false;
  }
  error_ = "none";
  return true;
}