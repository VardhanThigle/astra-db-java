package org.apache.beam.sdk.io.astra.ratelimiter;



import com.datastax.oss.driver.shaded.guava.common.util.concurrent.RateLimiter;
import org.apache.beam.sdk.transforms.DoFn;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.junit.MockitoJUnitRunner;

import static org.junit.Assert.assertEquals;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;


@RunWith(MockitoJUnitRunner.class)

public class AstraDBPerThreadRateLimiterFnTest {
  @Test
  public void testSetupCreatesRateLimiter() {
    double permitsPerSecond = 10.0;
    RateLimiter mockRateLimiter = mock(RateLimiter.class);

    try (MockedStatic<RateLimiter> mockedStatic = Mockito.mockStatic(RateLimiter.class)) {
      mockedStatic.when(() -> RateLimiter.create(anyDouble())).thenReturn(mockRateLimiter);

      AstraDBPerThreadRateLimiterFn<String> fn = AstraDBPerThreadRateLimiterFn.create(permitsPerSecond);
      fn.setup();

      // Verification
      mockedStatic.verify(() -> RateLimiter.create(permitsPerSecond));
    }
  }
  @Test
  public void testProcessElementAcquiresPermit() throws Exception {
    double permitsPerSecond = 10.0;
    RateLimiter mockRateLimiter = mock(RateLimiter.class);
    DoFn.ProcessContext mockContext = mock(DoFn.ProcessContext.class);
    String element = "test-element";

    // Set up the mock context
    when(mockContext.element()).thenReturn(element);

    try (MockedStatic<RateLimiter> mockedStatic = Mockito.mockStatic(RateLimiter.class)) {
      mockedStatic.when(() -> RateLimiter.create(permitsPerSecond)).thenReturn(mockRateLimiter);


      AstraDBPerThreadRateLimiterFn<String> fn = AstraDBPerThreadRateLimiterFn.create(
          permitsPerSecond);
      fn.setup();
      fn.processElement(mockContext);

      // Verification steps
      verify(mockRateLimiter).acquire();
      verify(mockContext).output(element);
    }

  }

}