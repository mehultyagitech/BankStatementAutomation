// Simple token bucket rate limiter
// Banking API limit: 50 req/sec

const RATE_LIMIT = 50;
const INTERVAL_MS = 1000;

class RateLimiter {
  constructor(limit = RATE_LIMIT, intervalMs = INTERVAL_MS) {
    this.limit = limit;
    this.intervalMs = intervalMs;
    this.tokens = limit;
    this.lastRefill = Date.now();
  }

  _refill() {
    const now = Date.now();
    const elapsed = now - this.lastRefill;
    if (elapsed >= this.intervalMs) {
      this.tokens = this.limit;
      this.lastRefill = now;
    }
  }

  async acquire() {
    return new Promise((resolve) => {
      const attempt = () => {
        this._refill();
        if (this.tokens > 0) {
          this.tokens--;
          resolve();
        } else {
          // Wait until next refill window
          const wait = this.intervalMs - (Date.now() - this.lastRefill);
          setTimeout(attempt, wait > 0 ? wait : 10);
        }
      };
      attempt();
    });
  }
}

const bankingApiLimiter = new RateLimiter();

module.exports = { bankingApiLimiter };
