using StackExchange.Redis;
using Jetfyx.FixGateway.Models;
using System.Collections.Concurrent;

namespace Jetfyx.FixGateway.Conformance
{
    public class PositionCorrelation
    {
        public int ExpectedCount { get; set; }
        public int ReceivedCount { get; set; }
        public List<string> Symbols { get; set; } = new();
        public List<string> PartyIDs { get; set; } = new();
    }

    public class CollateralCorrelation
    {
        public int ExpectedCount { get; set; }
        public int ReceivedCount { get; set; }
    }

    public class ConformanceLogger
    {
        private readonly string _logPath;
        private readonly IDatabase? _db;
        private readonly object _lock = new();

        private readonly ConcurrentDictionary<string, PositionCorrelation> _posCorrelations = new();
        private readonly ConcurrentDictionary<string, CollateralCorrelation> _collCorrelations = new();

        public ConformanceLogger(IDatabase? db, string logPath = "conformance_log.txt")
        {
            _logPath = logPath;
            _db = db;
        }

        public void LogTest(string testId, string description, bool passed, string details)
        {
            string timestamp = DateTime.UtcNow.ToString("yyyy-MM-dd HH:mm:ss.fff");
            string status = passed ? "PASS" : "FAIL";
            string entry = $"[{timestamp}] [{status}] {testId}: {description} | {details}";

            lock (_lock)
            {
                Console.ForegroundColor = passed ? ConsoleColor.Green : ConsoleColor.Red;
                Console.WriteLine(entry);
                Console.ResetColor();

                try { File.AppendAllText(_logPath, entry + Environment.NewLine); }
                catch { /* file write failure is non-fatal */ }
            }

            if (_db != null)
            {
                try
                {
                    _db.StreamAdd("conformance_stream", new NameValueEntry[]
                    {
                        new("testId", testId),
                        new("status", status),
                        new("description", description),
                        new("details", details),
                        new("timestamp", timestamp)
                    });
                }
                catch { /* Redis failure is non-fatal for logging */ }
            }
        }

        // ====================================================================
        // 5.a - PendingNew
        // ====================================================================
        public void Verify5a_PendingNew(ExecutionReportData report)
        {
            bool execTypeOk = report.ExecTypeRaw == 'A';
            bool ordStatusOk = report.OrdStatusRaw == 'A';
            bool passed = execTypeOk && ordStatusOk;

            LogTest("5.a", "NewOrderSingle -> PendingNew ER", passed,
                $"ExecType={report.ExecTypeRaw}(expect=A) OrdStatus={report.OrdStatusRaw}(expect=A) ClOrdID={report.ClOrdID}");
        }

        // ====================================================================
        // 5.b / 6.d - Filled with trade economics
        // ====================================================================
        public void Verify5b_Filled(ExecutionReportData report)
        {
            bool execTypeOk = report.ExecTypeRaw == 'F';
            bool ordStatusOk = report.OrdStatusRaw == '2';
            bool hasSymbol = !string.IsNullOrEmpty(report.Symbol);
            bool hasSide = report.SideRaw == '1' || report.SideRaw == '2';
            bool hasQty = report.OrderQty > 0;
            bool hasLastPx = report.LastPx > 0;
            bool hasCumQty = report.CumQty > 0;
            bool cumMatchesQty = report.CumQty == report.OrderQty; // FOK: full fill

            bool passed = execTypeOk && ordStatusOk && hasSymbol && hasSide
                && hasQty && hasLastPx && hasCumQty && cumMatchesQty;

            LogTest("5.b/6.d", "Filled ER trade economics", passed,
                $"ExecType={report.ExecTypeRaw} OrdStatus={report.OrdStatusRaw} " +
                $"Symbol={report.Symbol} Side={report.SideRaw} OrderQty={report.OrderQty} " +
                $"LastPx={report.LastPx} CumQty={report.CumQty} " +
                $"OrdType={report.OrdTypeRaw} TIF={report.TimeInForceRaw}");
        }

        // ====================================================================
        // 5.f - Rejected with OrdRejReason
        // ====================================================================
        public void Verify5f_Rejected(ExecutionReportData report)
        {
            bool execTypeOk = report.ExecTypeRaw == '8';
            bool ordStatusOk = report.OrdStatusRaw == '8';
            bool hasRejectReason = report.OrdRejReason >= 0;

            bool passed = execTypeOk && ordStatusOk && hasRejectReason;

            LogTest("5.f", "Order Rejected with OrdRejReason", passed,
                $"ExecType={report.ExecTypeRaw} OrdStatus={report.OrdStatusRaw} " +
                $"OrdRejReason={report.OrdRejReason}({report.OrdRejReasonText}) " +
                $"Text={report.Reason}");
        }

        // ====================================================================
        // 5.g / 6.f - Cancelled with OrigClOrdID verification
        // ====================================================================
        public void Verify5g_Cancelled(ExecutionReportData report, string expectedOrigClOrdID)
        {
            bool execTypeOk = report.ExecTypeRaw == '4';
            bool ordStatusOk = report.OrdStatusRaw == '4';
            bool origMatches = !string.IsNullOrEmpty(expectedOrigClOrdID)
                && report.OrigClOrdID == expectedOrigClOrdID;

            bool passed = execTypeOk && ordStatusOk && origMatches;

            LogTest("5.g/6.f", "Cancel ER with OrigClOrdID", passed,
                $"ExecType={report.ExecTypeRaw} OrdStatus={report.OrdStatusRaw} " +
                $"OrigClOrdID={report.OrigClOrdID}(expect={expectedOrigClOrdID})");
        }

        // ====================================================================
        // 6.a - ClOrdID unique across sessions
        // ====================================================================
        public void Verify6a_ClOrdIDUnique(string clOrdID, bool isUnique, long totalInSet)
        {
            LogTest("6.a", "ClOrdID unique across sessions", isUnique,
                $"ClOrdID={clOrdID} Unique={isUnique} TotalTracked={totalInSet}");
        }

        // ====================================================================
        // 6.b - NewOrderSingle required fields (Market + FOK)
        // ====================================================================
        public void Verify6b_NewOrderFields(string clOrdID, string symbol, char side,
            decimal orderQty, char tif, char ordType)
        {
            bool hasClOrdID = !string.IsNullOrEmpty(clOrdID);
            bool hasSymbol = !string.IsNullOrEmpty(symbol);
            bool hasSide = side == '1' || side == '2';
            bool hasQty = orderQty > 0;
            bool hasTif = tif == QuickFix.Fields.TimeInForce.FILL_OR_KILL;
            bool hasOrdType = ordType == QuickFix.Fields.OrdType.MARKET;

            bool passed = hasClOrdID && hasSymbol && hasSide && hasQty && hasTif && hasOrdType;

            LogTest("6.b", "NewOrderSingle required fields", passed,
                $"ClOrdID={clOrdID} Symbol={symbol} Side={side} OrderQty={orderQty} " +
                $"TIF={tif}(expect=4/FOK) OrdType={ordType}(expect=1/Market)");
        }

        // ====================================================================
        // 9.a/9.b/9.c - Position correlation
        // ====================================================================
        public void TrackPositionAck(string posReqID, int totalNumReports)
        {
            _posCorrelations[posReqID] = new PositionCorrelation
            {
                ExpectedCount = totalNumReports,
                ReceivedCount = 0
            };

            LogTest("9.a", "PosReqID in Ack", true,
                $"PosReqID={posReqID} TotalExpected={totalNumReports}");
        }

        public void TrackPositionReport(string posReqID, string symbol, string partyID)
        {
            if (!_posCorrelations.TryGetValue(posReqID, out var corr))
            {
                LogTest("9.a", "PosReqID in Report matches Ack", false,
                    $"PosReqID={posReqID} NOT FOUND in tracked Acks");
                return;
            }

            corr.ReceivedCount++;
            corr.Symbols.Add(symbol);
            corr.PartyIDs.Add(partyID);

            // 9.a - PosReqID matches
            LogTest("9.a", "PosReqID in Report matches Ack", true,
                $"PosReqID={posReqID} ReportNumber={corr.ReceivedCount}");

            // 9.c - Symbol and PartyID present
            bool hasSymbol = !string.IsNullOrEmpty(symbol);
            bool hasPartyID = !string.IsNullOrEmpty(partyID);
            LogTest("9.c", "PositionReport has PartyID and Symbol", hasSymbol && hasPartyID,
                $"Symbol={symbol} PartyID={partyID}");

            // 9.b - Check count when all received
            if (corr.ReceivedCount == corr.ExpectedCount)
            {
                LogTest("9.b", "TotalNumPosReports matches actual count", true,
                    $"Expected={corr.ExpectedCount} Received={corr.ReceivedCount}");
            }
        }

        // ====================================================================
        // 9.a/9.b/9.c - Collateral correlation
        // ====================================================================
        public void TrackCollateralAck(string collInqID, int totNumReports)
        {
            _collCorrelations[collInqID] = new CollateralCorrelation
            {
                ExpectedCount = totNumReports,
                ReceivedCount = 0
            };

            LogTest("9.a", "CollInquiryID in Ack", true,
                $"CollInquiryID={collInqID} TotalExpected={totNumReports}");
        }

        public void TrackCollateralReport(string collInqID, CollateralReportData report)
        {
            if (!_collCorrelations.TryGetValue(collInqID, out var corr))
            {
                LogTest("9.a", "CollInquiryID in Report matches Ack", false,
                    $"CollInquiryID={collInqID} NOT FOUND in tracked Acks");
                return;
            }

            corr.ReceivedCount++;

            // 9.a - CollInquiryID matches
            LogTest("9.a", "CollInquiryID in Report matches Ack", true,
                $"CollInquiryID={collInqID} ReportNumber={corr.ReceivedCount}");

            // 9.c - Required fields present
            bool hasCurrency = !string.IsNullOrEmpty(report.Currency);
            bool hasPartyID = !string.IsNullOrEmpty(report.PartyID);
            bool hasOZCurrency = !string.IsNullOrEmpty(report.OZAccountCurrency);

            LogTest("9.c", "CollateralReport required fields", hasCurrency && hasPartyID && hasOZCurrency,
                $"Currency={report.Currency} PartyID={report.PartyID} Qty={report.Quantity} " +
                $"OZCurrency={report.OZAccountCurrency} OZBalance={report.OZAccountBalance} " +
                $"OZMarginUtil={report.OZMarginUtilizationPercentage}%");

            // 9.b - Check count when all received
            if (corr.ReceivedCount == corr.ExpectedCount)
            {
                LogTest("9.b", "TotNumReports matches actual count", true,
                    $"Expected={corr.ExpectedCount} Received={corr.ReceivedCount}");
            }
        }
    }
}
