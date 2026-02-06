using QuickFix;
using QuickFix.Fields;
using System;
using System.Globalization;
using System.Collections.Concurrent;
using QuickFix.FIX44;
using StackExchange.Redis;
using Newtonsoft.Json;
using Jetfyx.FixGateway.Models;
using Jetfyx.FixGateway.Conformance;
using System.Collections.Generic;

namespace Jetfyx.FixGateway
{
    public class FixApplication : MessageCracker, IApplication
    {
        private ConnectionMultiplexer? _redis;
        private ISubscriber? _pub;   // For Quotes (Speed - Pub/Sub)
        private IDatabase? _db;      // For Trades (Safety - Streams)
        private SessionID? _tradeSessionID;
        private ConformanceLogger? _conformance;

        // Track cancel OrigClOrdIDs for conformance 5.g/6.f verification
        private readonly ConcurrentDictionary<string, string> _pendingCancels = new();

        public void OnCreate(SessionID sessionID)
        {
            try
            {
                if (_redis == null || !_redis.IsConnected)
                {
                    // Connect to Redis
                    _redis = ConnectionMultiplexer.Connect("localhost,password=JetFyx2026,abortConnect=false");

                    // 1. Get Subscriber for High-Speed Quotes (Radio)
                    _pub = _redis.GetSubscriber();

                    // 2. Get Database for Durable Trades (Mailbox)
                    _db = _redis.GetDatabase();

                    // 3. Initialize Conformance Logger
                    _conformance = new ConformanceLogger(_db);

                    Console.WriteLine("[REDIS] Connected successfully (PubSub + Streams + Conformance Ready).");
                }
            }
            catch (Exception ex) { Console.WriteLine($"[REDIS ERROR] {ex.Message}"); }
        }

        public void OnLogon(SessionID sessionID)
        {
            Console.WriteLine($"[FIX] LOGON SUCCESS: {sessionID}");
            if (sessionID.SenderCompID.Contains("T"))
            {
                _tradeSessionID = sessionID;
                Console.WriteLine("[TRADE] Ready for conformance testing.");
            }
            else if (sessionID.SenderCompID == "Jetfyx_Q")
            {
                // --- THE MASTER PRODUCTION LIST (FIXED) ---
                var symbolList = new List<string>
                {
                    // 1. FX MAJORS
                    "EURUSD", "USDJPY", "GBPUSD", "USDCHF", "AUDUSD", "NZDUSD", "USDCAD",

                    // 2. FX MINORS
                    "AUDCAD", "AUDCHF", "AUDJPY", "CADCHF", "CADJPY", "CHFJPY",
                    "EURAUD", "EURCAD", "EURCHF", "EURGBP", "EURJPY", "EURNZD", "GBPAUD",
                    "GBPCAD", "GBPCHF", "GBPJPY", "GBPNZD", "NZDCAD", "NZDCHF", "NZDJPY",

                    // 3. FX EXOTICS (Removed Forbidden Symbols)
                    "USDCZK", "USDDKK", "USDHKD", "USDHUF", /* "USDMXN", */ "USDNOK",
                    "USDPLN", "USDSGD", "USDSEK", "USDZAR",

                    // 4. METALS
                    "XAUUSD", "XAGUSD",

                    // 5. ENERGIES (OIL) - REMOVED FORBIDDEN
                    /* "WTI", "BRENT", */

                    // 6. INDICES
                    "AUS200", "ESP35", "FRA40", "GER30",
                    /* "JP225", */ "UK100", "US30",
                    "NAS100"
                };

                Console.WriteLine($">>>  SENDING FULL MARKET SUBSCRIPTION ({symbolList.Count} SYMBOLS)...");

                foreach (var symbol in symbolList)
                {
                    var reqID = "REQ_" + symbol + "_" + DateTime.Now.Ticks;

                    var mdReq = new MarketDataRequest(
                        new MDReqID(reqID),
                        new SubscriptionRequestType('1'), // Snapshot + Updates
                        new MarketDepth(1)
                    );
                    mdReq.SetField(new MDUpdateType(0));

                    var entryTypes = new MarketDataRequest.NoMDEntryTypesGroup();
                    entryTypes.Set(new MDEntryType('0')); // Bid
                    mdReq.AddGroup(entryTypes);
                    entryTypes.Set(new MDEntryType('1')); // Ask
                    mdReq.AddGroup(entryTypes);

                    var symGroup = new MarketDataRequest.NoRelatedSymGroup();
                    symGroup.Set(new Symbol(symbol));
                    mdReq.AddGroup(symGroup);

                    Session.SendToTarget(mdReq, sessionID);
                    System.Threading.Thread.Sleep(20); // Throttle
                }
            }
        }

        public void OnLogout(SessionID sessionID) { Console.WriteLine($"[FIX] Logout: {sessionID}"); }

        public void ToAdmin(QuickFix.Message message, SessionID sessionID)
        {
            if (message.Header.GetString(Tags.MsgType) == MsgType.LOGON)
            {
                message.SetField(new Password("j76ZE41Y"));
                message.SetField(new ResetSeqNumFlag(true));
            }
        }

        public void FromAdmin(QuickFix.Message m, SessionID s) { }
        public void ToApp(QuickFix.Message m, SessionID s) { }
        public void FromApp(QuickFix.Message m, SessionID s) { Crack(m, s); }

        public void ProcessOrderRequest(JetFyxOrderRequest req)
        {
            Console.WriteLine($"[ROUTER] Processing: {req.RequestType.ToUpper()} | Symbol: {req.Symbol}");

            switch (req.RequestType.ToUpper())
            {
                case "NEW":
                    SendOrder(req);
                    break;
                case "CANCEL":
                    CancelOrder(req);
                    break;
                default:
                    SendOrder(req);
                    break;
            }
        }

        // ====================================================================
        // TYPE A & B: SEND ENTRY ORDER
        // ====================================================================
        public void SendOrder(JetFyxOrderRequest req)
        {
            if (_tradeSessionID == null)
            {
                Console.WriteLine("[ERROR] No Trade Session connected! Wait for LOGON.");
                return;
            }

            // Conformance 6.a: Cross-session ClOrdID uniqueness via Redis Set
            if (_db != null)
            {
                bool isNew = _db.SetAdd("clordid:history", req.ClOrdID);
                long totalTracked = _db.SetLength("clordid:history");
                _conformance?.Verify6a_ClOrdIDUnique(req.ClOrdID, isNew, totalTracked);

                if (!isNew)
                {
                    Console.WriteLine($"[CONFORMANCE FAIL] Duplicate ClOrdID detected: {req.ClOrdID}");
                    return;
                }
            }

            char ordType = req.OrderType.ToUpper() switch
            {
                "MARKET" => OrdType.MARKET,
                "LIMIT" => OrdType.LIMIT,
                "STOP" => OrdType.STOP,
                _ => OrdType.MARKET
            };

            char tif = req.TimeInForce.ToUpper() switch
            {
                "FOK" => QuickFix.Fields.TimeInForce.FILL_OR_KILL,
                "GTC" => QuickFix.Fields.TimeInForce.GOOD_TILL_CANCEL,
                _ => QuickFix.Fields.TimeInForce.FILL_OR_KILL
            };

            var order = new NewOrderSingle(
                new ClOrdID(req.ClOrdID),
                new Symbol(req.Symbol),
                new Side(req.Side == "Buy" ? Side.BUY : Side.SELL),
                new TransactTime(DateTime.UtcNow),
                new OrdType(ordType)
            );

            order.SetField(new OrderQty(req.Quantity));
            order.SetField(new QuickFix.Fields.TimeInForce(tif));

            if (ordType == OrdType.LIMIT && req.Price > 0) order.SetField(new Price(req.Price));
            if (ordType == OrdType.STOP && req.Price > 0) order.SetField(new StopPx(req.Price));

            // Conformance 6.b: Verify outbound NOS fields
            char sideChar = req.Side == "Buy" ? Side.BUY : Side.SELL;
            _conformance?.Verify6b_NewOrderFields(req.ClOrdID, req.Symbol, sideChar, req.Quantity, tif, ordType);

            Session.SendToTarget(order, _tradeSessionID);
            Console.WriteLine($"[SENT] {req.OrderType} {req.Side} {req.Symbol} Qty={req.Quantity} ID={req.ClOrdID}");
        }

        // ====================================================================
        // ORDER CANCEL REQUEST (35=F)
        // ====================================================================
        public void CancelOrder(JetFyxOrderRequest req)
        {
            if (_tradeSessionID == null) return;

            // Conformance 6.a: ClOrdID uniqueness for cancel request too
            if (_db != null)
            {
                bool isNew = _db.SetAdd("clordid:history", req.ClOrdID);
                long totalTracked = _db.SetLength("clordid:history");
                _conformance?.Verify6a_ClOrdIDUnique(req.ClOrdID, isNew, totalTracked);

                if (!isNew)
                {
                    Console.WriteLine($"[CONFORMANCE FAIL] Duplicate cancel ClOrdID: {req.ClOrdID}");
                    return;
                }
            }

            // Conformance 6.f: Track OrigClOrdID -> cancel ClOrdID mapping
            _pendingCancels[req.ClOrdID] = req.OrigClOrdID;
            Console.WriteLine($"[CONFORMANCE 6.f] Cancel: OrigClOrdID={req.OrigClOrdID} -> ClOrdID={req.ClOrdID}");

            var cancelReq = new OrderCancelRequest(
                new OrigClOrdID(req.OrigClOrdID),
                new ClOrdID(req.ClOrdID),
                new Symbol(req.Symbol),
                new Side(req.Side == "Buy" ? Side.BUY : Side.SELL),
                new TransactTime(DateTime.UtcNow)
            );
            cancelReq.SetField(new OrderQty(req.Quantity));
            Session.SendToTarget(cancelReq, _tradeSessionID);
            Console.WriteLine($"[SENT] CANCEL for OrigClOrdID={req.OrigClOrdID} CancelID={req.ClOrdID}");
        }

        // ====================================================================
        // EXECUTION REPORT HANDLER (35=8) - CONFORMANCE ENHANCED
        // ====================================================================
        public void OnMessage(ExecutionReport msg, SessionID sessionID)
        {
            try
            {
                char ordStatus = msg.OrdStatus.Value;
                char execType = msg.ExecType.Value;

                string statusText = ordStatus switch
                {
                    OrdStatus.PENDING_NEW => "PendingNew",
                    OrdStatus.NEW => "New",
                    OrdStatus.FILLED => "Filled",
                    OrdStatus.PARTIALLY_FILLED => "PartialFill",
                    OrdStatus.REJECTED => "Rejected",
                    OrdStatus.CANCELED => "Cancelled",
                    _ => $"Other({ordStatus})"
                };

                string execTypeText = execType switch
                {
                    ExecType.PENDING_NEW => "PendingNew",
                    ExecType.NEW => "New",
                    ExecType.TRADE => "Trade",
                    ExecType.REJECTED => "Rejected",
                    ExecType.CANCELED => "Canceled",
                    _ => $"Other({execType})"
                };

                // Build full conformance report
                var report = new ExecutionReportData
                {
                    ClOrdID = msg.ClOrdID.Value,
                    OrderID = msg.IsSetOrderID() ? msg.OrderID.Value : "",
                    Status = statusText,
                    ExecType = execTypeText,
                    ExecTypeRaw = execType,
                    OrdStatusRaw = ordStatus,
                    AvgPx = msg.IsSetAvgPx() ? msg.AvgPx.Value : 0,
                    Reason = msg.IsSetText() ? msg.Text.Value : "",
                    Timestamp = DateTime.UtcNow,

                    // Trade economics
                    Symbol = msg.IsSetSymbol() ? msg.Symbol.Value : "",
                    Side = msg.IsSetSide() ? (msg.Side.Value == QuickFix.Fields.Side.BUY ? "Buy" : "Sell") : "",
                    SideRaw = msg.IsSetSide() ? msg.Side.Value : ' ',
                    OrderQty = msg.IsSetOrderQty() ? msg.OrderQty.Value : 0,
                    LastPx = msg.IsSetLastPx() ? msg.LastPx.Value : 0,
                    LastQty = msg.IsSetLastQty() ? msg.LastQty.Value : 0,
                    CumQty = msg.IsSetCumQty() ? msg.CumQty.Value : 0,
                    LeavesQty = msg.IsSetLeavesQty() ? msg.LeavesQty.Value : 0,

                    // Order classification
                    OrdType = msg.IsSetOrdType() ? (msg.OrdType.Value switch
                    {
                        QuickFix.Fields.OrdType.MARKET => "Market",
                        QuickFix.Fields.OrdType.LIMIT => "Limit",
                        QuickFix.Fields.OrdType.STOP => "Stop",
                        _ => $"Other({msg.OrdType.Value})"
                    }) : "",
                    OrdTypeRaw = msg.IsSetOrdType() ? msg.OrdType.Value : ' ',
                    TimeInForce = msg.IsSetTimeInForce() ? (msg.TimeInForce.Value switch
                    {
                        QuickFix.Fields.TimeInForce.FILL_OR_KILL => "FOK",
                        QuickFix.Fields.TimeInForce.GOOD_TILL_CANCEL => "GTC",
                        QuickFix.Fields.TimeInForce.IMMEDIATE_OR_CANCEL => "IOC",
                        _ => $"Other({msg.TimeInForce.Value})"
                    }) : "",
                    TimeInForceRaw = msg.IsSetTimeInForce() ? msg.TimeInForce.Value : ' ',

                    // Reject info
                    OrdRejReason = msg.IsSetField(103) ? msg.GetInt(103) : -1,

                    // IDs
                    ExecID = msg.IsSetExecID() ? msg.ExecID.Value : "",
                    OrigClOrdID = msg.IsSetOrigClOrdID() ? msg.OrigClOrdID.Value : ""
                };

                // Map reject reason code
                if (report.OrdRejReason >= 0)
                {
                    report.OrdRejReasonText = report.OrdRejReason switch
                    {
                        0 => "Broker option",
                        1 => "Unknown symbol",
                        2 => "Exchange closed",
                        3 => "Order exceeds limit",
                        5 => "Unknown order",
                        6 => "Duplicate order",
                        99 => "Other",
                        _ => $"Code({report.OrdRejReason})"
                    };
                }

                string json = JsonConvert.SerializeObject(report);

                if (_db != null)
                {
                    _db.StreamAdd("trade_stream", "json", json);
                    Console.WriteLine($"[STREAM SAVED] {execTypeText}/{statusText} for {msg.ClOrdID}");
                }
                else
                {
                    Console.WriteLine("[ERROR] Redis DB not connected! Trade NOT saved!");
                }

                // Conformance verification
                if (report.ExecTypeRaw == ExecType.PENDING_NEW)
                    _conformance?.Verify5a_PendingNew(report);

                if (report.ExecTypeRaw == ExecType.TRADE && report.OrdStatusRaw == OrdStatus.FILLED)
                    _conformance?.Verify5b_Filled(report);

                if (report.ExecTypeRaw == ExecType.REJECTED)
                    _conformance?.Verify5f_Rejected(report);

                if (report.ExecTypeRaw == ExecType.CANCELED)
                {
                    // Look up the expected OrigClOrdID from our pending cancels
                    string expectedOrigClOrdID = "";
                    if (_pendingCancels.TryRemove(report.ClOrdID, out var origId))
                        expectedOrigClOrdID = origId;
                    _conformance?.Verify5g_Cancelled(report, expectedOrigClOrdID);
                }
            }
            catch (Exception ex) { Console.WriteLine($"[ERROR] ExecutionReport: {ex.Message}"); }
        }

        // ====================================================================
        // REQUEST FOR POSITIONS (35=AN) - CONFORMANCE 8.a
        // ====================================================================
        public void SendRequestForPositions(string account)
        {
            if (_tradeSessionID == null)
            {
                Console.WriteLine("[ERROR] No Trade Session connected!");
                return;
            }

            string posReqID = "POS_" + Guid.NewGuid().ToString("N")[..12];

            var req = new RequestForPositions();
            req.SetField(new PosReqID(posReqID));
            req.SetField(new PosReqType(PosReqType.POSITIONS));
            req.SetField(new Account(account));
            req.SetField(new AccountType(AccountType.ACCOUNT_IS_CARRIED_ON_CUSTOMER_SIDE_OF_BOOKS));
            req.SetField(new ClearingBusinessDate(DateTime.UtcNow.ToString("yyyyMMdd")));
            req.SetField(new TransactTime(DateTime.UtcNow));
            req.SetField(new SubscriptionRequestType('0')); // Snapshot

            var partyGroup = new RequestForPositions.NoPartyIDsGroup();
            partyGroup.SetField(new PartyID(account));
            partyGroup.SetField(new PartyIDSource(PartyIDSource.PROPRIETARY_CUSTOM_CODE));
            partyGroup.SetField(new PartyRole(PartyRole.CLIENT_ID));
            req.AddGroup(partyGroup);

            Session.SendToTarget(req, _tradeSessionID);
            Console.WriteLine($"[SENT] RequestForPositions PosReqID={posReqID} Account={account}");
        }

        // ====================================================================
        // REQUEST FOR POSITIONS ACK (35=AO)
        // ====================================================================
        public void OnMessage(RequestForPositionsAck msg, SessionID sessionID)
        {
            try
            {
                string posReqID = msg.IsSetPosReqID() ? msg.PosReqID.Value : "";
                int posReqResult = msg.PosReqResult.Value;
                int totalReports = msg.IsSetTotalNumPosReports() ? msg.TotalNumPosReports.Value : 0;

                var data = new PositionReportData
                {
                    MessageType = "Ack",
                    PosReqID = posReqID,
                    PosReqResult = posReqResult,
                    TotalNumPosReports = totalReports,
                    Account = msg.IsSetAccount() ? msg.Account.Value : "",
                    Timestamp = DateTime.UtcNow
                };

                string json = JsonConvert.SerializeObject(data);
                if (_db != null)
                    _db.StreamAdd("position_stream", "json", json);

                _conformance?.TrackPositionAck(posReqID, totalReports);
                Console.WriteLine($"[CONFORMANCE 8.a] PosReqAck: PosReqID={posReqID} Result={posReqResult} TotalReports={totalReports}");
            }
            catch (Exception ex) { Console.WriteLine($"[ERROR] PosReqAck: {ex.Message}"); }
        }

        // ====================================================================
        // POSITION REPORT (35=AP)
        // ====================================================================
        public void OnMessage(PositionReport msg, SessionID sessionID)
        {
            try
            {
                string posReqID = msg.IsSetPosReqID() ? msg.PosReqID.Value : "";
                int totalReports = msg.IsSetTotalNumPosReports() ? msg.TotalNumPosReports.Value : 0;

                // Extract PartyID from Parties group
                string partyID = "";
                if (msg.IsSetField(Tags.NoPartyIDs))
                {
                    var partyGroup = new PositionReport.NoPartyIDsGroup();
                    msg.GetGroup(1, partyGroup);
                    partyID = partyGroup.IsSetPartyID() ? partyGroup.PartyID.Value : "";
                }

                // Extract position quantities
                decimal longQty = 0, shortQty = 0;
                if (msg.IsSetField(Tags.NoPositions))
                {
                    int posCount = msg.GetInt(Tags.NoPositions);
                    var posGroup = new PositionReport.NoPositionsGroup();
                    for (int i = 1; i <= posCount; i++)
                    {
                        msg.GetGroup(i, posGroup);
                        if (posGroup.IsSetLongQty()) longQty += posGroup.LongQty.Value;
                        if (posGroup.IsSetShortQty()) shortQty += posGroup.ShortQty.Value;
                    }
                }

                var data = new PositionReportData
                {
                    MessageType = "Report",
                    PosReqID = posReqID,
                    PosMaintRptID = msg.PosMaintRptID.Value,
                    TotalNumPosReports = totalReports,
                    PosReqResult = msg.PosReqResult.Value,
                    Account = msg.IsSetAccount() ? msg.Account.Value : "",
                    Symbol = msg.IsSetSymbol() ? msg.Symbol.Value : "",
                    PartyID = partyID,
                    SettlPrice = msg.IsSetSettlPrice() ? msg.SettlPrice.Value : 0,
                    LongQty = longQty,
                    ShortQty = shortQty,
                    Text = msg.IsSetText() ? msg.Text.Value : "",
                    Timestamp = DateTime.UtcNow
                };

                string json = JsonConvert.SerializeObject(data);
                if (_db != null)
                    _db.StreamAdd("position_stream", "json", json);

                _conformance?.TrackPositionReport(posReqID, data.Symbol, partyID);
                Console.WriteLine($"[CONFORMANCE 9] PositionReport: PosReqID={posReqID} Symbol={data.Symbol} " +
                    $"PartyID={partyID} Long={longQty} Short={shortQty}");
            }
            catch (Exception ex) { Console.WriteLine($"[ERROR] PositionReport: {ex.Message}"); }
        }

        // ====================================================================
        // COLLATERAL INQUIRY (35=BB) - CONFORMANCE 8.b
        // ====================================================================
        public void SendCollateralInquiry(string account)
        {
            if (_tradeSessionID == null)
            {
                Console.WriteLine("[ERROR] No Trade Session connected!");
                return;
            }

            string collInqID = "COLL_" + Guid.NewGuid().ToString("N")[..12];

            var inquiry = new CollateralInquiry();
            inquiry.SetField(new CollInquiryID(collInqID));
            inquiry.SetField(new SubscriptionRequestType('0')); // Snapshot
            inquiry.SetField(new Account(account));

            Session.SendToTarget(inquiry, _tradeSessionID);
            Console.WriteLine($"[SENT] CollateralInquiry CollInquiryID={collInqID} Account={account}");
        }

        // ====================================================================
        // COLLATERAL INQUIRY ACK (35=BG)
        // ====================================================================
        public void OnMessage(CollateralInquiryAck msg, SessionID sessionID)
        {
            try
            {
                string collInqID = msg.CollInquiryID.Value;
                int status = msg.CollInquiryStatus.Value;
                int totalReports = msg.IsSetTotNumReports() ? msg.TotNumReports.Value : 0;

                var data = new CollateralReportData
                {
                    MessageType = "Ack",
                    CollInquiryID = collInqID,
                    TotNumReports = totalReports,
                    Timestamp = DateTime.UtcNow
                };

                string json = JsonConvert.SerializeObject(data);
                if (_db != null)
                    _db.StreamAdd("collateral_stream", "json", json);

                _conformance?.TrackCollateralAck(collInqID, totalReports);
                Console.WriteLine($"[CONFORMANCE 8.b] CollInqAck: ID={collInqID} Status={status} TotalReports={totalReports}");
            }
            catch (Exception ex) { Console.WriteLine($"[ERROR] CollInqAck: {ex.Message}"); }
        }

        // ====================================================================
        // COLLATERAL REPORT (35=BA) - WITH CUSTOM TAGS 8880/8881/8882
        // ====================================================================
        public void OnMessage(CollateralReport msg, SessionID sessionID)
        {
            try
            {
                string collInqID = msg.IsSetCollInquiryID() ? msg.CollInquiryID.Value : "";
                string collRptID = msg.CollRptID.Value;
                int totNumReports = msg.IsSetTotNumReports() ? msg.TotNumReports.Value : 0;

                // Standard fields
                string currency = msg.IsSetCurrency() ? msg.Currency.Value : "";
                decimal quantity = msg.IsSetQuantity() ? msg.Quantity.Value : 0;
                string account = msg.IsSetAccount() ? msg.Account.Value : "";

                // Extract PartyID
                string partyID = "";
                if (msg.IsSetField(Tags.NoPartyIDs))
                {
                    var partyGroup = new CollateralReport.NoPartyIDsGroup();
                    msg.GetGroup(1, partyGroup);
                    partyID = partyGroup.IsSetPartyID() ? partyGroup.PartyID.Value : "";
                }

                // Custom oneZero tags - raw field access (ValidateUserDefinedFields=N in trade.cfg)
                string ozAccountCurrency = msg.IsSetField(8880) ? msg.GetString(8880) : "";
                decimal ozAccountBalance = msg.IsSetField(8881)
                    ? decimal.Parse(msg.GetString(8881), CultureInfo.InvariantCulture) : 0;
                decimal ozMarginUtil = msg.IsSetField(8882)
                    ? decimal.Parse(msg.GetString(8882), CultureInfo.InvariantCulture) : 0;

                var data = new CollateralReportData
                {
                    MessageType = "Report",
                    CollInquiryID = collInqID,
                    CollRptID = collRptID,
                    TotNumReports = totNumReports,
                    CollStatus = msg.CollStatus.Value,
                    Currency = currency,
                    Quantity = quantity,
                    PartyID = partyID,
                    Account = account,
                    OZAccountCurrency = ozAccountCurrency,
                    OZAccountBalance = ozAccountBalance,
                    OZMarginUtilizationPercentage = ozMarginUtil,
                    Text = msg.IsSetText() ? msg.Text.Value : "",
                    Timestamp = DateTime.UtcNow
                };

                string json = JsonConvert.SerializeObject(data);
                if (_db != null)
                    _db.StreamAdd("collateral_stream", "json", json);

                _conformance?.TrackCollateralReport(collInqID, data);
                Console.WriteLine($"[CONFORMANCE 9] CollateralReport: CollInqID={collInqID} Currency={currency} " +
                    $"Balance={ozAccountBalance} MarginUtil={ozMarginUtil}% PartyID={partyID}");
            }
            catch (Exception ex) { Console.WriteLine($"[ERROR] CollReport: {ex.Message}"); }
        }

        // ====================================================================
        // MARKET DATA HANDLER (KEEPS USING PUB/SUB FOR SPEED)
        // ====================================================================
        public void OnMessage(MarketDataSnapshotFullRefresh msg, SessionID sessionID)
        {
            try
            {
                string symbol = msg.Symbol.Value;
                decimal bid = 0, ask = 0;

                int entryCount = msg.NoMDEntries.Value;
                var group = new QuickFix.FIX44.MarketDataSnapshotFullRefresh.NoMDEntriesGroup();

                for (int i = 1; i <= entryCount; i++)
                {
                    msg.GetGroup(i, group);
                    char type = group.MDEntryType.Value;
                    if (type == '0')
                    {
                        bid = group.MDEntryPx.Value; // Bid
                    }
                    else if (type == '1')
                    {
                        ask = group.MDEntryPx.Value; // Ask
                    }
                }

                // PUBLISH QUOTE (PubSub is fine here)
                var pricePayload = new { Symbol = symbol, Bid = bid, Ask = ask, Timestamp = DateTime.UtcNow };
                string json = JsonConvert.SerializeObject(pricePayload);

                if (_pub != null)
                {
                    _pub.Publish(RedisChannel.Literal($"quotes.{symbol}"), json);
                }
            }
            catch (Exception ex) { Console.WriteLine($"[ERROR] Processing Price: {ex.Message}"); }
        }

        public void OnMessage(MarketDataRequestReject msg, SessionID sessionID)
        {
            Console.WriteLine($"[REJECT] Market Data: {msg.Text.Value}");
        }
        public void OnMessage(QuoteCancel msg, SessionID sessionID)
        {
            string quoteID = msg.IsSetQuoteID() ? msg.QuoteID.Value : "UnknownID";

            Console.ForegroundColor = ConsoleColor.Magenta;
            Console.WriteLine($"[QUOTE CANCEL] QuoteID={quoteID}");
            Console.ResetColor();
        }
    }
}
