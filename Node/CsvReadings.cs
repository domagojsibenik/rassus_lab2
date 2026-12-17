using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

public class CsvReadings
{
    private readonly List<ReadingDTO> readings = new List<ReadingDTO>();
    private readonly Stopwatch timer;

    public CsvReadings(string path, Stopwatch timer)
    {
        this.timer = timer;
        string[] lines = File.ReadAllLines(path);


        for (int i = 1; i < lines.Length; i++)
        {
            if (string.IsNullOrWhiteSpace(lines[i]))
            {
                continue;
            }

            string[] values = lines[i].Split(',');

            ReadingDTO reading = new ReadingDTO
            {
                Temperature = Parse(values[0]),
                Pressure = Parse(values[1]),
                Humidity = Parse(values[2]),
                Co = Parse(values[3]),
                No2 = Parse(values[4]),
                So2 = Parse(values[5])
            };

            readings.Add(reading);
        }

    }

    private double? Parse(string value)
    {
        value = value.Trim();

        if (value == "" || value.Equals("null", StringComparison.OrdinalIgnoreCase) || value.Equals("nan", StringComparison.OrdinalIgnoreCase))
        {
            return null;
        }

        return double.Parse(value, CultureInfo.InvariantCulture);
    }

    public ReadingDTO Current()
    {
        int seconds = (int)timer.Elapsed.TotalSeconds;
        return readings[seconds % 100];
    }
}