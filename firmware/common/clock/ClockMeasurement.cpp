#include "ClockMeasurement.h"

#include <cmath>

void ClockMeasurementWindow::reset() {
  haveTimestamp_ = false;
  previousTimestamp_ = 0;
  firstLocalUs_ = 0;
  lastLocalUs_ = 0;
  cumulativeTicks_ = 0;
  samples_ = 0;
  regressionSamples_ = 0;
  meanTicks_ = 0.0;
  meanLocalUs_ = 0.0;
  covarianceTicksLocal_ = 0.0;
  varianceTicks_ = 0.0;
}

uint64_t ClockMeasurementWindow::elapsedUs(uint64_t localUs) const {
  if (!haveTimestamp_ || localUs < firstLocalUs_) {
    return 0;
  }
  return localUs - firstLocalUs_;
}

bool ClockMeasurementWindow::add(uint16_t timestamp, uint64_t localUs) {
  if (!haveTimestamp_) {
    haveTimestamp_ = true;
    previousTimestamp_ = timestamp;
    firstLocalUs_ = localUs;
    lastLocalUs_ = localUs;
    samples_ = 1;
    return true;
  }
  if (localUs < lastLocalUs_) {
    reset();
    return false;
  }
  if (localUs - lastLocalUs_ > kMaximumSampleGapUs) {
    reset();
    return add(timestamp, localUs);
  }
  const uint16_t delta = static_cast<uint16_t>(timestamp - previousTimestamp_);
  previousTimestamp_ = timestamp;
  if (!delta) {
    return false;
  }
  cumulativeTicks_ += delta;
  lastLocalUs_ = localUs;
  ++samples_;

  // Use only samples with a distinct local time. Several FIFO records drained
  // in one poll share one local timestamp and add no timing information.
  if (localUs == firstLocalUs_ || localUs == 0) {
    return true;
  }
  const double x = static_cast<double>(cumulativeTicks_);
  const double y = static_cast<double>(localUs - firstLocalUs_);
  ++regressionSamples_;
  const double dx = x - meanTicks_;
  const double dy = y - meanLocalUs_;
  meanTicks_ += dx / regressionSamples_;
  meanLocalUs_ += dy / regressionSamples_;
  covarianceTicksLocal_ += dx * (y - meanLocalUs_);
  varianceTicks_ += dx * (x - meanTicks_);
  return true;
}

bool ClockMeasurementWindow::ready(uint64_t localUs) const {
  return haveTimestamp_ && regressionSamples_ >= 20 &&
         elapsedUs(localUs) >= kMinimumWindowUs;
}

bool ClockMeasurementWindow::calculate(ClockMeasurement& result) const {
  if (!haveTimestamp_ || regressionSamples_ < 20 || varianceTicks_ <= 0.0) {
    return false;
  }
  result.ticks = cumulativeTicks_;
  result.elapsedUs = lastLocalUs_ - firstLocalUs_;
  result.samples = samples_;
  result.hz = (varianceTicks_ / covarianceTicksLocal_) * 1000000.0;
  result.ppm = (result.hz / 32000.0 - 1.0) * 1000000.0;
  return std::isfinite(result.hz) && result.hz > 0.0 &&
         std::isfinite(result.ppm);
}

void ClockMeasurementAccumulator::reset() {
  window_.reset();
  last_ = {};
  measured_ = false;
}

bool ClockMeasurementAccumulator::add(uint16_t timestamp, uint64_t localUs,
                                      ClockMeasurement& completed) {
  if (!window_.add(timestamp, localUs)) {
    return false;
  }
  if (!window_.ready(localUs)) {
    return false;
  }
  ClockMeasurement next;
  if (!window_.calculate(next)) {
    window_.reset();
    return false;
  }
  last_ = next;
  measured_ = true;
  completed = next;
  // Start the next 20 s window at the current timestamp so capture continues
  // updating health without leaving an unmeasured gap.
  window_.reset();
  window_.add(timestamp, localUs);
  return true;
}