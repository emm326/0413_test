#pragma once

#include <cstddef>
#include <cstdint>

struct ClockMeasurement {
  double hz = 0.0;
  double ppm = 0.0;
  uint64_t ticks = 0;
  uint64_t elapsedUs = 0;
  uint32_t samples = 0;
};

// Fits the sensor's wrapping 16-bit FIFO timestamps against ESP32 local time.
// The slope is the actual CLKIN frequency; converting tick deltas with a
// nominal 32 kHz constant would hide a wrong clock and cannot be used here.
class ClockMeasurementWindow {
 public:
  static constexpr uint64_t kMinimumWindowUs = 20000000ULL;
  // Do not join samples across an idle gap. A capture can start long
  // after the boot probe, and the 16-bit timestamp cannot prove how
  // many ticks elapsed while the sensor FIFO was stopped.
  static constexpr uint64_t kMaximumSampleGapUs = 250000ULL;

  void reset();
  bool add(uint16_t timestamp, uint64_t localUs);
  bool calculate(ClockMeasurement& result) const;
  bool ready(uint64_t localUs) const;
  uint32_t samples() const { return samples_; }
  uint64_t elapsedUs(uint64_t localUs) const;
  uint64_t ticks() const { return cumulativeTicks_; }

 private:
  bool haveTimestamp_ = false;
  uint16_t previousTimestamp_ = 0;
  uint64_t firstLocalUs_ = 0;
  uint64_t lastLocalUs_ = 0;
  uint64_t cumulativeTicks_ = 0;
  uint32_t samples_ = 0;
  uint32_t regressionSamples_ = 0;
  double meanTicks_ = 0.0;
  double meanLocalUs_ = 0.0;
  double covarianceTicksLocal_ = 0.0;
  double varianceTicks_ = 0.0;
};

class ClockMeasurementAccumulator {
 public:
  void reset();
  bool add(uint16_t timestamp, uint64_t localUs, ClockMeasurement& completed);
  bool measured() const { return measured_; }
  double hz() const { return last_.hz; }
  double ppm() const { return last_.ppm; }
  uint64_t ticks() const { return last_.ticks; }
  uint64_t elapsedUs() const { return last_.elapsedUs; }
  uint32_t samples() const { return last_.samples; }
  const ClockMeasurement& last() const { return last_; }

 private:
  ClockMeasurementWindow window_;
  ClockMeasurement last_;
  bool measured_ = false;
};