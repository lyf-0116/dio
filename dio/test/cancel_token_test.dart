import 'dart:async';
import 'dart:typed_data' show Uint8List;

import 'package:dio/dio.dart';
import 'package:dio/src/adapters/io_adapter.dart';
import 'package:dio_test/util.dart';
import 'package:mockito/mockito.dart';
import 'package:test/test.dart';

import 'mock/http_mock.mocks.dart';

void main() {
  group(CancelToken, () {
    test('cancel returns the correct DioException', () async {
      final token = CancelToken();
      const reason = 'cancel';

      expectLater(
        token.whenCancel,
        completion(
          matchesDioException(DioExceptionType.cancel),
        ),
      );
      token.requestOptions = RequestOptions();
      token.cancel(reason);
      token.cancel('after cancelled');
      expect(token.cancelError?.error, reason);
    });

    test('cancel without use does not throw (#1765)', () async {
      CancelToken().cancel();
    });

    test('cancels multiple requests', () async {
      final client = MockHttpClient();
      final token = CancelToken();
      const reason = 'cancel';
      final dio = Dio()
        ..httpClientAdapter = IOHttpClientAdapter(
          createHttpClient: () => client,
        );

      final requests = <MockHttpClientRequest>[];
      when(client.openUrl(any, any)).thenAnswer((_) async {
        final request = MockHttpClientRequest();
        requests.add(request);
        when(request.close()).thenAnswer((_) async {
          final response = MockHttpClientResponse();
          when(response.headers).thenReturn(MockHttpHeaders());
          when(response.statusCode).thenReturn(200);
          await Future.delayed(const Duration(milliseconds: 200));
          return response;
        });
        return request;
      });

      final futures = [
        dio.get('https://pub.dev', cancelToken: token),
        dio.get('https://pub.dev', cancelToken: token),
      ];

      for (final future in futures) {
        expectLater(
          future,
          throwsDioException(
            DioExceptionType.cancel,
            matcher: isA<DioException>().having(
              (e) => e.error,
              'error',
              reason,
            ),
          ),
        );
      }

      await Future.delayed(const Duration(milliseconds: 100));
      token.cancel(reason);

      expect(requests, hasLength(2));

      try {
        await Future.wait(futures);
      } catch (_) {
        // ignore, just waiting here till all futures are completed.
      }

      for (final request in requests) {
        verify(request.abort()).called(1);
      }
    });

    test('throws if cancelled before making requests', () async {
      final cancelToken = CancelToken();

      bool walkThroughHandlers = false;
      final interceptor = QueuedInterceptorsWrapper(
        onRequest: (options, handler) {
          walkThroughHandlers = true;
          handler.next(options);
        },
      );

      cancelToken.cancel();
      final dio = Dio();
      dio.interceptors.add(interceptor);
      await expectLater(
        () => dio.get('/test', cancelToken: cancelToken),
        throwsDioException(
          DioExceptionType.cancel,
          matcher: isA<DioException>(),
        ),
      );
      expect(walkThroughHandlers, isFalse);
    });

    test('cancelling during request encoding prevents dispatch', () async {
      final adapter = _FlakyAdapter();
      final dio = Dio()..httpClientAdapter = adapter;
      final token = CancelToken();
      final encodingStarted = Completer<void>();
      final encoded = Completer<List<int>>();
      addTearDown(() => dio.close(force: true));

      final request = dio.post<void>(
        'https://example.com/encode',
        data: 'payload',
        cancelToken: token,
        options: Options(
          requestEncoder: (_, __) {
            encodingStarted.complete();
            return encoded.future;
          },
        ),
      );
      final cancelled = expectLater(
        request,
        throwsDioException(DioExceptionType.cancel),
      );

      await encodingStarted.future;
      token.cancel('cancel during encoding');
      encoded.complete([1]);
      await cancelled;
      await Future<void>.delayed(Duration.zero);

      expect(adapter.requestCount, 0);
    });

    test('cancelling during a retry prevents redispatch', () async {
      final adapter = _FlakyAdapter();
      final dio = Dio()..httpClientAdapter = adapter;
      final retry = _RetryAllInterceptor(dio);
      final token = CancelToken();
      dio.interceptors.add(retry);
      addTearDown(() => dio.close(force: true));

      final request = dio.get(
        'https://example.com/retry',
        cancelToken: token,
      );
      final cancelled = expectLater(
        request,
        throwsDioException(DioExceptionType.cancel),
      );

      await retry.retryStarted.future;
      token.cancel('cancel during retry');
      retry.retryGate.complete();
      await cancelled;
      // Let the retry callback resume and attempt its nested fetch.
      await Future<void>.delayed(Duration.zero);

      expect(adapter.requestCount, 1);
    });
  });

  test(
    'deallocates HttpClientRequest',
    () async {
      final client = MockHttpClient();
      final dio = Dio();
      dio.httpClientAdapter = IOHttpClientAdapter(
        createHttpClient: () => client,
      );
      final token = CancelToken();
      final requests = <MockHttpClientRequest>{};
      final requestsReferences = <WeakReference<MockHttpClientRequest>>{};
      when(client.openUrl(any, any)).thenAnswer((_) async {
        final request = MockHttpClientRequest();
        requests.add(request);
        requestsReferences.add(WeakReference(request));
        when(request.close()).thenAnswer((_) async {
          final response = MockHttpClientResponse();
          when(response.headers).thenReturn(MockHttpHeaders());
          when(response.statusCode).thenReturn(200);
          when(response.reasonPhrase).thenReturn('OK');
          when(response.isRedirect).thenReturn(false);
          when(response.redirects).thenReturn([]);
          when(response.cast())
              .thenAnswer((_) => const Stream<Uint8List>.empty());
          await Future.delayed(const Duration(milliseconds: 200));
          return response;
        });
        when(request.abort()).thenAnswer((realInvocation) {
          requests.remove(request);
        });
        return request;
      });

      final futures = [
        dio.get('https://does.not.exists', cancelToken: token),
        dio.get('https://does.not.exists', cancelToken: token),
      ];
      for (final future in futures) {
        expectLater(
          future,
          throwsDioException(DioExceptionType.cancel),
        );
      }

      // Opening requests.
      await Future.delayed(const Duration(milliseconds: 100));
      token.cancel();
      // Aborting requests.
      await Future.delayed(const Duration(seconds: 1));
      expect(requests, isEmpty);

      try {
        await Future.wait(futures);
      } catch (_) {
        // Waiting here until all futures are completed.
      }
      expect(requests, isEmpty);
      expect(requestsReferences, hasLength(2));

      // GC.
      produceGarbage();
      await Future.delayed(const Duration(seconds: 1));
      expect(requestsReferences.every((e) => e.target == null), isTrue);
    },
    tags: ['gc'],
    testOn: 'vm',
  );
}

class _FlakyAdapter implements HttpClientAdapter {
  int requestCount = 0;

  @override
  Future<ResponseBody> fetch(
    RequestOptions options,
    Stream<Uint8List>? requestStream,
    Future<void>? cancelFuture,
  ) async {
    requestCount++;
    throw DioException(
      requestOptions: options,
      type: DioExceptionType.connectionError,
    );
  }

  @override
  void close({bool force = false}) {}
}

class _RetryAllInterceptor extends Interceptor {
  _RetryAllInterceptor(this.dio);

  final Dio dio;
  final retryStarted = Completer<void>();
  final retryGate = Completer<void>();

  @override
  Future<void> onError(
    DioException err,
    ErrorInterceptorHandler handler,
  ) async {
    retryStarted.complete();
    await retryGate.future;
    try {
      handler.resolve(await dio.fetch(err.requestOptions));
    } on DioException catch (e) {
      handler.next(e);
    }
  }
}
