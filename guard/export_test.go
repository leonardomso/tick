package guard

// NewRateLimiterForTest accepts a period below 1us. With such a period a test can look
// at each nanosecond, as the model does.
func NewRateLimiterForTest(policy RatePolicy) *RateLimiter {
	return newRateLimiter(policy.Count, policy.Per, policy.Burst)
}
