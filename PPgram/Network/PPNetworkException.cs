using System;

namespace PPgram.Network;

public sealed class PPNetworkException(string message, Exception? innerException = null) : Exception(message, innerException);
