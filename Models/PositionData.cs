namespace Jetfyx.FixGateway.Models
{
    public class PositionReportData
    {
        public string PosReqID { get; set; } = "";           // Tag 710
        public string PosMaintRptID { get; set; } = "";      // Tag 721
        public int TotalNumPosReports { get; set; }          // Tag 727
        public int PosReqResult { get; set; }                // Tag 728: 0=Valid, 2=No positions
        public string Account { get; set; } = "";            // Tag 1
        public string Symbol { get; set; } = "";             // Tag 55
        public string PartyID { get; set; } = "";            // Tag 448
        public decimal SettlPrice { get; set; }              // Tag 730
        public decimal LongQty { get; set; }                 // Tag 704
        public decimal ShortQty { get; set; }                // Tag 705
        public string Text { get; set; } = "";
        public DateTime Timestamp { get; set; }
        public string MessageType { get; set; } = "";        // "Ack" or "Report"
    }
}
