using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

public sealed class EmulatedSystemClock
{
    private readonly long startTime = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
    private readonly double jitter = Random.Shared.Next(20) / 100.0;

    private long offsetMilliseconds;
    private long lastTimestamp;

    public long CurrentTimeMillis()
    {
        long current = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        long diff = current - startTime;

        long wholeSeconds = diff / 1000;
        double adjustedDiff = diff * Math.Pow(1 + jitter, wholeSeconds);
        long roundedDiff = (long)Math.Floor(adjustedDiff + 0.5);

        return startTime + roundedDiff + offsetMilliseconds;
    }

    public long OnSend()
    {
        return CurrentTimeMillis();
    }

    public void OnReceive(long receivedTimestamp)
    {
        long now = CurrentTimeMillis();

        if (now <= receivedTimestamp)
        {
            offsetMilliseconds += receivedTimestamp + 1 - now;
        }
    }
}