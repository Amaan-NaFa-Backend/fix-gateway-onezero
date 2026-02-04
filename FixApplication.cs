using QuickFix;
using QuickFix.Fields;
using System;
using QuickFix.FIX44; 
using StackExchange.Redis;
using Newtonsoft.Json;
using Jetfyx.FixGateway.Models;
using System.Collections.Generic;

namespace Jetfyx.FixGateway
{
    public class FixApplication : MessageCracker, IApplication
    {
        private ConnectionMultiplexer? _redis;
        private ISubscriber? _pub;   // For Quotes (Speed - Pub/Sub)
        private IDatabase? _db;      // For Trades (Safety - Streams)
        private SessionID? _tradeSessionID;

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

                    Console.WriteLine("[REDIS] Connected successfully (PubSub + Streams Ready).");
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
                Console.WriteLine("[TRADE] Ready for 5.a and 5.b.");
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

            char ordType = req.OrderType.ToUpper() switch
            {
                "MARKET" => OrdType.MARKET,
                "LIMIT" => OrdType.LIMIT,
                "STOP" => OrdType.STOP,
                _ => OrdType.MARKET
            };

            char tif = req.TimeInForce.ToUpper() switch
            {
                "IOC" => QuickFix.Fields.TimeInForce.IMMEDIATE_OR_CANCEL,
                "GTC" => QuickFix.Fields.TimeInForce.GOOD_TILL_CANCEL,
                "FOK" => QuickFix.Fields.TimeInForce.FILL_OR_KILL,
                _ => QuickFix.Fields.TimeInForce.IMMEDIATE_OR_CANCEL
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

            Session.SendToTarget(order, _tradeSessionID);
            Console.WriteLine($"[SENT] {req.OrderType} {req.Side} {req.Symbol} Qty={req.Quantity} ID={req.ClOrdID}");
        }

        public void CancelOrder(JetFyxOrderRequest req)
        {
            if (_tradeSessionID == null) return;
            var cancelReq = new OrderCancelRequest(
                new OrigClOrdID(req.OrigClOrdID),
                new ClOrdID(req.ClOrdID),
                new Symbol(req.Symbol),
                new Side(req.Side == "Buy" ? Side.BUY : Side.SELL),
                new TransactTime(DateTime.UtcNow)
            );
            cancelReq.SetField(new OrderQty(req.Quantity));
            Session.SendToTarget(cancelReq, _tradeSessionID);
        }

        // ====================================================================
        // TRADE HANDLER (NOW USES REDIS STREAMS)
        // ====================================================================
        public void OnMessage(ExecutionReport msg, SessionID sessionID)
        {
            try
            {
                char ordStatus = msg.OrdStatus.Value;
                string statusText = "Unknown";
                string extraInfo = "";

                if (ordStatus == OrdStatus.PENDING_NEW) statusText = "PendingNew"; 
                else if (ordStatus == OrdStatus.FILLED) statusText = "Filled";
                else if (ordStatus == OrdStatus.REJECTED)
                {
                    statusText = "Rejected";
                    extraInfo = msg.IsSetText() ? msg.Text.Value : "Rejected";
                }
                else if (ordStatus == OrdStatus.CANCELED)
                {
                    statusText = "Cancelled";
                    extraInfo = msg.IsSetText() ? msg.Text.Value : "Cancelled";
                }
                else statusText = "Other";

                var update = new 
                { 
                    ClOrdID = msg.ClOrdID.Value,
                    OrderID = msg.IsSetOrderID() ? msg.OrderID.Value : "",
                    Status = statusText,
                    Price = msg.IsSetAvgPx() ? msg.AvgPx.Value : 0,
                    Reason = extraInfo,
                    Timestamp = DateTime.UtcNow
                };
                
                string json = JsonConvert.SerializeObject(update);

                // --- CRITICAL FIX: USE REDIS STREAMS FOR TRADES ---
                if (_db != null)
                {
                    // StreamAddAsync writes to disk (Safe)
                    // "trade_stream" is the Key
                    // "json" is the Field Name, json is the Value
                    _db.StreamAdd("trade_stream", "json", json);
                    Console.WriteLine($"[STREAM SAVED] {statusText} for {msg.ClOrdID}");
                }
                else
                {
                    Console.WriteLine("[ERROR] Redis DB not connected! Trade NOT saved!");
                }
            }
            catch (Exception ex) { Console.WriteLine($"[ERROR] {ex.Message}"); }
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
                    // Console.WriteLine($"[QUOTE] {json}");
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
