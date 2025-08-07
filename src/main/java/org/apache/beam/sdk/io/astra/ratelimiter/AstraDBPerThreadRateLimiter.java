package org.apache.beam.sdk.io.astra.ratelimiter;

import org.apache.beam.sdk.transforms.ParDo;
import com.google.auto.value.AutoValue;
import org.apache.beam.sdk.values.PCollection;

@AutoValue
public abstract class AstraDBPerThreadRateLimiter<T> extends AstraDbRateLimiter<T> {

  public static <T> AstraDBPerThreadRateLimiter<T> create(
      double permitsPerSecond) {
    return new AutoValue_AstraDBPerThreadRateLimiter<T>(permitsPerSecond);
  }

  abstract double permitsPerSecond();


  @Override
  public PCollection<T> expand(PCollection<T> input) {
    return input.apply(ParDo.of(AstraDBPerThreadRateLimiterFn.create(permitsPerSecond())));
  }
}
