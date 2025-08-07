package org.apache.beam.sdk.io.astra.ratelimiter;
import com.google.auto.value.AutoValue;
import org.apache.beam.sdk.transforms.DoFn;
import com.datastax.oss.driver.shaded.guava.common.util.concurrent.RateLimiter;

@AutoValue
public abstract class AstraDBPerThreadRateLimiterFn<T> extends DoFn<T, T> {

  public static <T> AstraDBPerThreadRateLimiterFn<T> create(double permitsPerSecond) {
    return new AutoValue_AstraDBPerThreadRateLimiterFn<>(permitsPerSecond);
  }

  abstract double permitsPerSecond();
  private transient RateLimiter rateLimiter = null;

    @Setup
    public void setup() {
      rateLimiter = RateLimiter.create(permitsPerSecond());
    }

    @ProcessElement
    public void processElement(ProcessContext context) {
      rateLimiter.acquire(); // This will block until a permit is available
      context.output(context.element());
    }


}
