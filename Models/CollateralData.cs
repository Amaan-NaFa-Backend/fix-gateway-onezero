using System.Globalization;

namespace Jetfyx.FixGateway.Models
{
    public class CollateralReportData
    {
        public string CollInquiryID { get; set; } = "";       // Tag 909
        public string CollRptID { get; set; } = "";           // Tag 908
        public int TotNumReports { get; set; }                // Tag 911
        public int CollStatus { get; set; }                   // Tag 910
        public string Currency { get; set; } = "";            // Tag 15
        public decimal Quantity { get; set; }                 // Tag 53
        public string PartyID { get; set; } = "";             // Tag 448
        public string Account { get; set; } = "";

        // oneZero custom tags
        public string OZAccountCurrency { get; set; } = "";              // Tag 8880
        public decimal OZAccountBalance { get; set; }                    // Tag 8881
        public decimal OZMarginUtilizationPercentage { get; set; }       // Tag 8882

        public string Text { get; set; } = "";
        public DateTime Timestamp { get; set; }
        public string MessageType { get; set; } = "";         // "Ack" or "Report"
    }
}
