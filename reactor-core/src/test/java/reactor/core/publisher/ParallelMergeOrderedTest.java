/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.AdditionalAnswers;
import org.mockito.Mockito;
import reactor.core.Scannable;
import reactor.core.TestLoggerExtension;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;
import reactor.test.ParameterizedTestWithName;
import reactor.test.StepVerifier;
import reactor.test.publisher.TestPublisher;
import reactor.test.util.TestLogger;
import reactor.util.concurrent.Queues;
import reactor.util.function.Tuple2;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class ParallelMergeOrderedTest {

	// see https://github.com/reactor/reactor-core/issues/1958
	@Test
	void dealsWithPrefetchLargerThanSmallBufferSize() {
		int parallelism = 2;  // parallelism must be > 1 to expose issue
		int bufferS = Queues.SMALL_BUFFER_SIZE;
		int orderedPrefetch = bufferS + 128; // if orderedPrefetch > bufferS then operator used to drop elements and eventually hang

		final AtomicInteger prev = new AtomicInteger(-1);

		Flux.range(0, 200_000)
		    .subscribeOn(Schedulers.newSingle("init", true))
		    .parallel(parallelism, bufferS)
		    .runOn(Schedulers.newParallel("process", parallelism, true), bufferS)
		    .map(i -> i)
		    .ordered(Comparator.comparing(i -> i), orderedPrefetch)
		    .as(StepVerifier::create)
		    .thenConsumeWhile(current -> {
			    int previous = prev.getAndSet(current);
			    try {
				    assertThat(current)
						    .withFailMessage("elements dropped: prev: %d, next: %d, lost: %d\n", previous, current, current - previous)
						    .isEqualTo(previous + 1);
			    }
			    catch (AssertionError ae) {
				    ae.printStackTrace();
			    }
			    return true;
		    })
		    .expectComplete()
		    .verify(Duration.ofSeconds(5)); //should run in 3s
	}

	@Test
	void railErrorDoesNotWaitForCancelledSource() {
		RuntimeException failure = new RuntimeException("boom");

		Flux.range(0, 3)
		    .parallel(2)
		    .doOnNext(i -> {
			    throw failure;
		    })
		    .ordered(Comparator.naturalOrder())
		    .as(StepVerifier::create)
		    .expectErrorMatches(e -> e == failure)
		    .verify(Duration.ofSeconds(5));
	}

	@ParameterizedTestWithName
	@ValueSource(longs = {0, 1})
	void railErrorCancelsOtherRailAndDiscardsBufferedValues(long initialRequest) {
		TestPublisher<Integer> first = TestPublisher.createNoncompliant(TestPublisher.Violation.DEFER_CANCELLATION);
		TestPublisher<Integer> second = TestPublisher.create();
		IllegalStateException failure = new IllegalStateException("boom");

		StepVerifier.create(ParallelFlux.from(first, second).ordered(Comparator.naturalOrder(), 4), initialRequest)
		            .then(() -> first.next(2, 3))
		            .then(() -> {
			            second.error(failure);
			            first.assertCancelled(1);
			            // A value was already in flight when the first rail saw cancellation.
			            first.next(4);
		            })
		            .expectErrorMatches(e -> e == failure)
		            .verifyThenAssertThat(Duration.ofSeconds(5))
		            .hasDiscardedExactly(2, 3, 4);
	}

	@Test
	void sharedSourceErrorIsReportedOnlyOnce() {
		RuntimeException failure = new RuntimeException("boom");

		Flux.<Integer>error(failure)
		    .parallel(4)
		    .ordered(Comparator.naturalOrder())
		    .as(StepVerifier::create)
		    .expectErrorMatches(e -> e == failure)
		    .verifyThenAssertThat(Duration.ofSeconds(5))
		    .hasNotDroppedErrors();
	}

	@Test
	void sharedSourceErrorDuringDrainIsNotCombinedWithItself() {
		TestPublisher<Integer> source = TestPublisher.create();
		RuntimeException failure = new RuntimeException("boom");

		Flux<Integer> ordered = source.flux()
		                              .parallel(2)
		                              .ordered(Comparator.naturalOrder())
		                              .doOnNext(i -> source.error(failure));

		StepVerifier.create(ordered, 0)
		            .then(() -> source.next(1, 2))
		            .thenRequest(1)
		            .expectNext(1)
		            .expectErrorMatches(e -> e == failure)
		            .verifyThenAssertThat(Duration.ofSeconds(5))
		            .hasNotDroppedErrors()
		            .hasDiscardedExactly(2);
	}

	@Test
	void distinctRailErrorIsDropped() {
		class EqualFailure extends RuntimeException {
			@Override
			public boolean equals(Object other) {
				return other instanceof EqualFailure;
			}

			@Override
			public int hashCode() {
				return 1;
			}
		}

		RuntimeException first = new EqualFailure();
		RuntimeException second = new EqualFailure();

		ParallelFlux.from(Flux.<Integer>error(first), Flux.<Integer>error(second))
		            .ordered(Comparator.naturalOrder())
		            .as(StepVerifier::create)
		            .expectErrorMatches(e -> e == first)
		            .verifyThenAssertThat(Duration.ofSeconds(5))
		            .hasDroppedErrorMatching(e -> e == second);
	}

	@Test
	void railFailsWhilePollingAnotherRail() {
		TestPublisher<Integer> first = TestPublisher.create();
		TestPublisher<Integer> second = TestPublisher.create();
		RuntimeException failure = new RuntimeException("boom");
		String key = "ParallelMergeOrderedTest";
		Thread testThread = Thread.currentThread();

		Hooks.addQueueWrapper(key, queue -> {
			if (Thread.currentThread() != testThread) {
				return queue;
			}
			Queue<?> wrapped = Mockito.mock(Queue.class, AdditionalAnswers.delegatesTo(queue));
			Mockito.doAnswer(invocation -> {
				Object value = queue.poll();
				if (Integer.valueOf(11).equals(value)) {
					// The first rail has a value, but the second has not been checked yet.
					second.error(failure);
				}
				return value;
			}).when(wrapped).poll();
			return wrapped;
		});
		try {
			ParallelFlux.from(first, second)
			            .ordered(Comparator.naturalOrder(), 2)
			            .as(StepVerifier::create)
			            .then(() -> first.next(11))
			            .expectErrorMatches(e -> e == failure)
			            .verifyThenAssertThat(Duration.ofSeconds(5))
			            .hasDiscardedExactly(11);
		}
		finally {
			Hooks.removeQueueWrapper(key);
		}
	}

	@Test
	@TestLoggerExtension.Redirect
	void synchronousRailErrorDoesNotReportDuplicateSubscription(TestLogger testLogger) {
		RuntimeException failure = new RuntimeException("boom");
		TestPublisher<Integer> second = TestPublisher.create();

		ParallelFlux.from(Flux.<Integer>error(failure), second)
		            .ordered(Comparator.naturalOrder())
		            .as(StepVerifier::create)
		            .expectErrorMatches(e -> e == failure)
		            .verify(Duration.ofSeconds(5));

		assertThat(second.subscribeCount()).isOne();
		second.assertCancelled(1);
		second.assertWasNotRequested();
		assertThat(testLogger.getOutContent()).doesNotContain("Duplicate Subscription");
	}

	@Test
	public void reorderingByIndex() {
		final int LOOPS = 100;
		final int PARALLELISM = 2;
		final List<Integer> ordered = Arrays.asList(1, 2, 3, 4, 5, 6, 7, 8, 9, 10);

		int notShuffled = 0;
		for (int i = 0; i < LOOPS; i++) {
			final Scheduler SCHEDULER = Schedulers.newParallel("test", PARALLELISM);
			final List<Integer> disordered = Collections.synchronizedList(new ArrayList<>());

			List<Integer> reordered = Flux.fromIterable(ordered)
			                         .hide()
			                         .index()
			                         .parallel(PARALLELISM)
			                         .runOn(SCHEDULER)
			                         .doOnNext(t2 -> disordered.add(t2.getT2()))
			                         .ordered(Comparator.comparing(Tuple2::getT1))
			                         .map(Tuple2::getT2)
			                         .collectList()
			                         .block();

			SCHEDULER.dispose();

			assertThat(reordered).containsExactlyElementsOf(ordered);
			assertThat(disordered).containsExactlyInAnyOrderElementsOf(ordered);

			try {
				assertThat(disordered).doesNotContainSequence(ordered);
				System.out.println("parallel shuffled the collection into " + disordered);
				break;
			}
			catch (AssertionError e) {
				notShuffled++;
			}
		}
		if (notShuffled > 0) {
			System.out.println("not shuffled loops: " + notShuffled);
		}

		assertThat(LOOPS - notShuffled)
				.as("at least one run shuffled")
				.isGreaterThan(0);
	}

	@Test
	public void rejectPrefetchZero() {
		assertThatIllegalArgumentException()
				.isThrownBy(() -> new ParallelMergeOrdered<>(null, 0, null))
				.withMessage("prefetch > 0 required but it was 0");
	}

	@Test
	public void rejectPrefetchNegative() {
		assertThatIllegalArgumentException()
				.isThrownBy(() -> new ParallelMergeOrdered<>(null,-1, null))
				.withMessage("prefetch > 0 required but it was -1");
	}

	@Test
	public void getPrefetch() {
		ParallelMergeOrdered<Integer> test = new ParallelMergeOrdered<>(null, 123, null);

		assertThat(test.getPrefetch()).isEqualTo(123);
	}

	@Test
	public void getPrefetchAPI() {
		Flux<Integer> test = Flux.range(1, 10)
		                         .parallel()
		                         .ordered(Comparator.naturalOrder(), 123);

		assertThat(test.getPrefetch()).isEqualTo(123);
	}

	@Test
	public void scanUnsafe() {
		ParallelFlux<Integer> source = Flux.range(1, 10)
		                                   .parallel(2);
		ParallelMergeOrdered<Integer> test = new ParallelMergeOrdered<>(source, 123, null);

		assertThat(test.scan(Scannable.Attr.PARENT)).isSameAs(source);
		assertThat(test.scan(Scannable.Attr.PREFETCH)).isEqualTo(123);
		assertThat(test.scan(Scannable.Attr.RUN_STYLE)).isSameAs(Scannable.Attr.RunStyle.SYNC);

		assertThat(test.scan(Scannable.Attr.NAME)).isNull();
	}
}
