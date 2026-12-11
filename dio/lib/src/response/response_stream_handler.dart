import 'dart:async';
import 'dart:typed_data';

import 'package:meta/meta.dart';

import '../adapter.dart';
import '../dio_exception.dart';
import '../options.dart';

/// An internal helper which handles functionality
/// common to all adapters. This function ensures that
/// all resources are closed when the request is finished
/// or cancelled.
///
/// - [options.receiveTimeout] between received chunks
/// - [options.onReceiveProgress] progress for received chunks
/// - [options.cancelToken] for cancellation while receiving
Stream<Uint8List> handleResponseStream(
  RequestOptions options,
  ResponseBody response, {
  @visibleForTesting void Function()? onReceiveTimeoutWatchCancelled,
}) {
  final source = response.stream;

  final receiveTimeout = options.receiveTimeout ?? Duration.zero;
  final receiveStopwatch = Stopwatch();
  Timer? receiveTimer;

  void stopWatchReceiveTimeout() {
    onReceiveTimeoutWatchCancelled?.call();
    receiveTimer?.cancel();
    receiveTimer = null;
    receiveStopwatch
      ..stop()
      ..reset();
  }

  late StreamSubscription<List<int>> responseSubscription;
  late int totalLength;
  bool sourceFinished = false;
  bool responseClosed = false;
  int receivedLength = 0;
  if (options.onReceiveProgress != null) {
    totalLength = response.contentLength;
  }

  void closeResponse() {
    if (!responseClosed) {
      responseClosed = true;
      response.close();
    }
  }

  final responseSink = StreamController<Uint8List>(
    onPause: () => responseSubscription.pause(),
    onResume: () => responseSubscription.resume(),
    onCancel: () {
      if (sourceFinished) {
        return null;
      }
      stopWatchReceiveTimeout();
      closeResponse();
      return responseSubscription.cancel();
    },
  );

  void watchReceiveTimeout() {
    if (receiveTimeout <= Duration.zero) {
      return;
    }
    // Not calling `stopWatchReceiveTimeout` to follow the semantic:
    // Watching the new receive timeout does not indicate the watch
    // has been cancelled.
    receiveTimer?.cancel();
    receiveStopwatch
      ..reset()
      ..start();
    receiveTimer = Timer(receiveTimeout, () {
      stopWatchReceiveTimeout();
      closeResponse();
      responseSubscription.cancel();
      responseSink.addErrorAndClose(
        DioException.receiveTimeout(
          timeout: receiveTimeout,
          requestOptions: options,
        ),
      );
    });
  }

  // Also start watching before the first chunk to cover the gap between
  // headers and body (see onData below for per-chunk reset).
  watchReceiveTimeout();

  responseSubscription = source.listen(
    (data) {
      watchReceiveTimeout();
      // Always true if the receive timeout was not set.
      if (!responseSink.isClosed &&
          receiveStopwatch.elapsed <= receiveTimeout) {
        responseSink.add(data);
        options.onReceiveProgress?.call(
          receivedLength += data.length,
          totalLength,
        );
      }
    },
    onError: (error, stackTrace) {
      sourceFinished = true;
      stopWatchReceiveTimeout();
      responseSink.addErrorAndClose(error, stackTrace);
    },
    onDone: () {
      sourceFinished = true;
      stopWatchReceiveTimeout();
      responseSubscription.cancel();
      responseSink.close();
    },
    cancelOnError: true,
  );

  options.cancelToken?.whenCancel.whenComplete(() {
    if (sourceFinished || responseSink.isClosed) {
      return;
    }
    stopWatchReceiveTimeout();
    // Close the response stream upon a cancellation.
    closeResponse();
    responseSubscription.cancel();
    responseSink.addErrorAndClose(options.cancelToken!.cancelError!);
  });
  return responseSink.stream;
}

extension on StreamController<Uint8List> {
  void addErrorAndClose(Object error, [StackTrace? stackTrace]) {
    if (!isClosed) {
      addError(error, stackTrace);
      close();
    }
  }
}
