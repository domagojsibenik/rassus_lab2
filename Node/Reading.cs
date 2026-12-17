using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;



public class Reading
{
    public int id { get; set; }
    public double? reading { get; set; }
    public long scalarTimestamp { get; set; }
    public Dictionary<int, int> vectorTimestamp { get; set; } = new();
}