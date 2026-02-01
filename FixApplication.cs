// using QuickFix;
// using QuickFix.Fields;
// using System;
// using QuickFix.FIX44; 
// using StackExchange.Redis;
// using Newtonsoft.Json;




// namespace Jetfyx.FixGateway

// {

//     public class FixApplication : MessageCracker, IApplication

//     {

// 	    private ConnectionMultiplexer _redis = null!;
//             private ISubscriber _pub = null!;
//             private bool _isRedisConnected = false;




//         public void OnCreate(SessionID sessionID)

//         { 

//             Console.WriteLine($"[FIX] Session created: {sessionID}");


// 	    try
//             {
//                 // Connect to the local Redis server on the VM
//                 _redis = ConnectionMultiplexer.Connect("localhost,password=JetFyx2026!,abortConnect=false");
//                 _pub = _redis.GetSubscriber();
//                 _isRedisConnected = true;

//                 Console.WriteLine("[REDIS]  Connected successfully!");
//             }
//             catch (Exception ex)
//             {
//                 Console.WriteLine($"[REDIS ERROR]  Could not connect: {ex.Message}");
//                 _isRedisConnected = false;
//             }


//         }
 

               

// 	public void OnLogon(SessionID sessionID)
// {
//     Console.WriteLine($"[FIX] LOGON SUCCESS: {sessionID}");

//     if (sessionID.SenderCompID == "Jetfyx_Q")
//     {
//         // --- THE MASTER PRODUCTION LIST (ALL 64 SYMBOLS) ---
//         var symbolList = new List<string>
//         {
//             // 1. FX MAJORS
//              "EURUSD", "USDJPY", "GBPUSD", "USDCHF", "AUDUSD", "NZDUSD", "USDCAD",
// 	      "EURUSD", "USDJPY",

//             // 2. FX MINORS
//             "AUDCAD", "AUDCHF", "AUDJPY", "CADCHF", "CADJPY", "CHFJPY",
//             "EURAUD", "EURCAD", "EURCHF", "EURGBP", "EURJPY", "EURNZD", "GBPAUD",
//             "GBPCAD", "GBPCHF", "GBPJPY", "GBPNZD", "NZDCAD", "NZDCHF", "NZDJPY",

//             // 3. FX EXOTICS
//             "USDCZK", "USDDKK", "USDHKD", "USDHUF", "USDMXN", "USDNOK",
//             "USDPLN", "USDSGD", "USDSEK", "USDZAR",

//             // 4. METALS
//             "XAUUSD", "XAGUSD",

//             // 5. ENERGIES (OIL)
//              "WTI", "BRENT",
               
//             // 6. INDICES
//             "AUS200", "ESP35", "FRA40", "GER30",
//             "JP225", "UK100", "US30", 
// 	    "NAS100"
	    
//         };

//         Console.WriteLine($">>>  SENDING FULL MARKET SUBSCRIPTION ({symbolList.Count} SYMBOLS)...");

//         foreach (var symbol in symbolList)
//         {
//             var reqID = "REQ_" + symbol + "_" + DateTime.Now.Ticks;

//             var mdReq = new MarketDataRequest(
//                 new MDReqID(reqID),
//                 new SubscriptionRequestType('1'), // Snapshot + Updates
//                 new MarketDepth(1)
//             );
//             mdReq.SetField(new MDUpdateType(0));

//             // Bid + Ask
//             var entryTypes = new MarketDataRequest.NoMDEntryTypesGroup();
//             entryTypes.Set(new MDEntryType('0'));
//             mdReq.AddGroup(entryTypes);
//             entryTypes.Set(new MDEntryType('1'));
//             mdReq.AddGroup(entryTypes);

//             // Symbol
//             var symGroup = new MarketDataRequest.NoRelatedSymGroup();
//             symGroup.Set(new Symbol(symbol));
//             mdReq.AddGroup(symGroup);

//             // Send
//             Session.SendToTarget(mdReq, sessionID);

//             // 20ms delay is enough to prevent a network spike, but fast enough to finish in 1 second
//             System.Threading.Thread.Sleep(20);
//         }
//     }
// }







//         public void OnLogout(SessionID sessionID)

//         {

//             Console.WriteLine($"[FIX] Logout: {sessionID}");

//         }
 
//         public void ToAdmin(QuickFix.Message message, SessionID sessionID)
//        	{
              
// 		if(message.Header.GetString(Tags.MsgType)== "A")
// 		{



//                    message.SetField(new QuickFix.Fields.EncryptMethod(0));

// 		   message.SetField(new QuickFix.Fields.HeartBtInt(30));
// 	 	   message.SetField(new QuickFix.Fields.Password("j76ZE41Y"));		   

		

         
//                if(sessionID.SenderCompID.EndsWith("Q"))
// 	       {
// 		       message.SetField(new QuickFix.Fields.ResetSeqNumFlag(true));
// 	       }

// 	     }
// 	}

             	
 
//         public void FromAdmin(QuickFix.Message message, SessionID sessionID) { 
	
// 		Console.WriteLine($"[FIX][ADMIN] {message}");
	
// 	}
 
//         public void ToApp(QuickFix.Message message, SessionID sessionID) {
// 		Console.WriteLine($"[OUTGOING] {message}");
// 	}
 
//         public void FromApp(QuickFix.Message message, SessionID sessionID)

//         {

//             Crack(message, sessionID);

//         }






//          // HANDLER 1: MARKET DATA (PRICE UPDATE) -> PUBLISH TO REDIS
//          // ---------------------------------------------------------
//        public void OnMessage(QuickFix.FIX44.MarketDataSnapshotFullRefresh msg, SessionID sessionID)
//       {
//          try
//         {
//         string symbol = msg.Symbol.Value;
        
//         // Variables to hold the data
//         decimal bid = 0;
//         decimal ask = 0;
//         decimal bidVol = 0; // New: Bid Volume
//         decimal askVol = 0; // New: Ask Volume

//         // --- 1. EXTRACT DATA (Safely Loop through Group) ---
//         int entryCount = msg.NoMDEntries.Value;
//         var group = new QuickFix.FIX44.MarketDataSnapshotFullRefresh.NoMDEntriesGroup();

//         for (int i = 1; i <= entryCount; i++)
//         {
//             msg.GetGroup(i, group); // Get the specific entry
            
//             // Check Entry Type: '0'=Bid, '1'=Ask
//             char type = group.MDEntryType.Value;

//             if (type == '0') // BID
//             {
//                 bid = group.MDEntryPx.Value;
//                 if (group.IsSetMDEntrySize()) 
//                     bidVol = group.MDEntrySize.Value; // Get Volume
//             }
//             else if (type == '1') // ASK
//             {
//                 ask = group.MDEntryPx.Value;
//                 if (group.IsSetMDEntrySize()) 
//                     askVol = group.MDEntrySize.Value; // Get Volume
//             }
//         }

//         // --- 2. PREPARE JSON DATA ---
//         var pricePayload = new
//         {
//             Symbol = symbol,      // Symbol
//             Bid = bid,         // Bid Price
//             Ask = ask,         // Ask Price
//             BidVol = bidVol,     // Bid Volume (New)
//             AskVol = askVol,     // Ask Volume (New)
//             Timestamp = DateTime.UtcNow // Time
//         };

//         string json = JsonConvert.SerializeObject(pricePayload);

//         // --- 3. PUBLISH TO REDIS ---
//         if (_isRedisConnected)
//         {
//             _pub.Publish(RedisChannel.Literal("market_data"), json);
//              Console.WriteLine($"[PUB] {json}"); // Uncomment to debug
//         }
//         else
//         {
//             Console.WriteLine($"[NO REDIS] {json}");
//         }
//     }
//     catch (Exception ex)
//     {
//         Console.WriteLine($"[ERROR] Processing Price: {ex.Message}");
//     }
// }










//         public void OnMessage(QuickFix.FIX44.MarketDataRequestReject msg, SessionID sessionID)
//         {

//         string reason = msg.IsSetText() ? msg.Text.Value : "Unknown Reason";
//         Console.WriteLine($"[ REJECT] The Server rejected our request. Reason: {reason}");


//         }


             



//          // HANDLER: QUOTE CANCEL (35=Z)
//         // ---------------------------------------------------------
//         // Requirement: Accept the cancel message without sending a Reject back.
//         public void OnMessage(QuickFix.FIX44.QuoteCancel msg, SessionID sessionID)
//         {
//             //  Logging  by this  function.
	    
//             string qid = msg.IsSetQuoteID() ? msg.QuoteID.Value : "UnknownID";
//             Console.WriteLine($"[QUOTE CANCEL] Server cancelled QuoteID: {qid}");
//         }

//     }

// }








// using QuickFix;
// using QuickFix.Fields;
// using System;
// using QuickFix.FIX44; 
// using StackExchange.Redis;
// using Newtonsoft.Json;
// using Jetfyx.FixGateway.Models;

// namespace Jetfyx.FixGateway
// {
//     public class FixApplication : MessageCracker, IApplication
//     {
//         private ConnectionMultiplexer _redis;
//         private ISubscriber _pub;
//         private SessionID? _tradeSessionID; 

//         // 1. CONNECT REDIS
//         public void OnCreate(SessionID sessionID) 
//         { 
//             try 
//             {
//                 // Connect only if not already connected
//                 if (_redis == null || !_redis.IsConnected)
//                 {
//                     _redis = ConnectionMultiplexer.Connect("localhost,password=JetFyx2026!,abortConnect=false");
//                     _pub = _redis.GetSubscriber();
//                     Console.WriteLine("[REDIS] Connected successfully.");
//                 }
//             }
//             catch (Exception ex) { Console.WriteLine($"[REDIS ERROR] {ex.Message}"); }
//         }

//         // 2. CAPTURE TRADE SESSION
//         public void OnLogon(SessionID sessionID)
//         {
//             Console.WriteLine($"[FIX] LOGON SUCCESS: {sessionID}");
//             if (sessionID.SenderCompID.Contains("T")) 
//             {
//                 _tradeSessionID = sessionID;
//                 Console.WriteLine("[TRADE] Ready for 5.a and 5.b.");
//             }
//         }

//         public void OnLogout(SessionID sessionID) { Console.WriteLine($"[FIX] Logout: {sessionID}"); }
        
//         public void ToAdmin(QuickFix.Message message, SessionID sessionID) 
//         {
//             if (message.Header.GetString(Tags.MsgType) == MsgType.LOGON)
//             {
//                 message.SetField(new Password("j76ZE41Y")); 
//                 message.SetField(new ResetSeqNumFlag(true));
//             }
//         }

//         public void FromAdmin(QuickFix.Message m, SessionID s) { }
//         public void ToApp(QuickFix.Message m, SessionID s) { }
//         public void FromApp(QuickFix.Message m, SessionID s) { Crack(m, s); }

//         // ====================================================================
//         // STEP 3: SENDING ORDER (Only Market Order)
//         // ====================================================================
//         public void SendOrder(JetFyxOrderRequest req)
//         {
//             if (_tradeSessionID == null) 
//             {
//                 Console.WriteLine("[ERROR] No Trade Session connected!");
//                 return;
//             }

//             var order = new NewOrderSingle(
//                 new ClOrdID(req.ClOrdID),
//                 new Symbol(req.Symbol),
//                 new Side(req.Side == "Buy" ? Side.BUY : Side.SELL),
//                 new TransactTime(DateTime.UtcNow),
//                 new OrdType(OrdType.MARKET) 
//             );

//             order.SetField(new OrderQty(req.Quantity));
//             order.SetField(new TimeInForce(TimeInForce.IMMEDIATE_OR_CANCEL));

//             // NO TAG 115 HERE. PURE TRADING ONLY.

//             Session.SendToTarget(order, _tradeSessionID);
//             Console.WriteLine($"[SENT] {req.Side} {req.Symbol} ID={req.ClOrdID}");
//         }

//         // ====================================================================
//         // STEP 4: HANDLING 5.a (PENDING) AND 5.b (FILLED)
//         // ====================================================================
//         public void OnMessage(ExecutionReport msg, SessionID sessionID)
//         {
//             try
//             {
//                 char ordStatus = msg.OrdStatus.Value;
//                 string statusText = "Unknown";

//                 // --- TEST CASE 5.a: PENDING NEW ---
//                 if (ordStatus == OrdStatus.PENDING_NEW) 
//                 {
//                     statusText = "PendingNew"; 
//                     Console.ForegroundColor = ConsoleColor.Cyan;
//                     Console.WriteLine($"[5.a PASSED] PENDING NEW received for {msg.ClOrdID}");
//                 }
//                 // --- TEST CASE 5.b: FILLED ---
//                 else if (ordStatus == OrdStatus.FILLED) 
//                 {
//                     statusText = "Filled";
//                     Console.ForegroundColor = ConsoleColor.Green;
//                     Console.WriteLine($"[5.b PASSED] FILLED received! Price: {msg.AvgPx} for {msg.ClOrdID}");
//                 }
                
//                 Console.ResetColor();

//                 // Send to Frontend via Redis
//                 var update = new 
//                 { 
//                     ClOrdID = msg.ClOrdID.Value, 
//                     Status = statusText,
//                     Price = msg.IsSetAvgPx() ? msg.AvgPx.Value : 0
//                 };
                
//                 // Fire and forget (Async)
//                 _pub.PublishAsync("trade_updates", JsonConvert.SerializeObject(update));
//             }
//             catch (Exception ex) { Console.WriteLine($"[ERROR] {ex.Message}"); }
//         }
//     }
// }
 

// using QuickFix;
// using QuickFix.Fields;
// using System;
// using QuickFix.FIX44; 
// using StackExchange.Redis;
// using Newtonsoft.Json;
// using Jetfyx.FixGateway.Models;

// namespace Jetfyx.FixGateway
// {
//     public class FixApplication : MessageCracker, IApplication
//     {
//         // FIX 1: Added '?' to make them Nullable (Silences CS8618)
//         private ConnectionMultiplexer? _redis;
//         private ISubscriber? _pub;
//         private SessionID? _tradeSessionID; 

//         // 1. CONNECT REDIS
//         public void OnCreate(SessionID sessionID) 
//         { 
//             try 
//             {
//                 // Connect only if not already connected
//                 if (_redis == null || !_redis.IsConnected)
//                 {
//                     _redis = ConnectionMultiplexer.Connect("localhost,password=JetFyx2026,abortConnect=false");
//                     _pub = _redis.GetSubscriber();
//                     Console.WriteLine("[REDIS] Connected successfully.");
//                 }
//             }
//             catch (Exception ex) { Console.WriteLine($"[REDIS ERROR] {ex.Message}"); }
//         }

//         // 2. CAPTURE TRADE SESSION
//         public void OnLogon(SessionID sessionID)
//         {
//             Console.WriteLine($"[FIX] LOGON SUCCESS: {sessionID}");
//             if (sessionID.SenderCompID.Contains("T")) 
//             {
//                 _tradeSessionID = sessionID;
//                 Console.WriteLine("[TRADE] Ready for 5.a and 5.b.");
//             }
//         }

//         public void OnLogout(SessionID sessionID) { Console.WriteLine($"[FIX] Logout: {sessionID}"); }
        
//         public void ToAdmin(QuickFix.Message message, SessionID sessionID) 
//         {
//             if (message.Header.GetString(Tags.MsgType) == MsgType.LOGON)
//             {
//                 message.SetField(new Password("j76ZE41Y")); 
//                 message.SetField(new ResetSeqNumFlag(true));
//             }
//         }

//         public void FromAdmin(QuickFix.Message m, SessionID s) { }
//         public void ToApp(QuickFix.Message m, SessionID s) { }
//         public void FromApp(QuickFix.Message m, SessionID s) { Crack(m, s); }

//         // ====================================================================
//         // STEP 3: SENDING ORDER
//         // ====================================================================
//         public void SendOrder(JetFyxOrderRequest req)
//         {
//             if (_tradeSessionID == null) 
//             {
//                 Console.WriteLine("[ERROR] No Trade Session connected!");
//                 return;
//             }

//             var order = new NewOrderSingle(
//                 new ClOrdID(req.ClOrdID),
//                 new Symbol(req.Symbol),
//                 new Side(req.Side == "Buy" ? Side.BUY : Side.SELL),
//                 new TransactTime(DateTime.UtcNow),
//                 new OrdType(OrdType.MARKET) 
//             );

//             order.SetField(new OrderQty(req.Quantity));
//             order.SetField(new TimeInForce(TimeInForce.IMMEDIATE_OR_CANCEL));

//             Session.SendToTarget(order, _tradeSessionID);
//             Console.WriteLine($"[SENT] {req.Side} {req.Symbol} ID={req.ClOrdID}");
//         }

//         // ====================================================================
//         // STEP 4: HANDLING 5.a (PENDING) AND 5.b (FILLED)
//         // ====================================================================
//         public void OnMessage(ExecutionReport msg, SessionID sessionID)
//         {
//             try
//             {
//                 char ordStatus = msg.OrdStatus.Value;
//                 string statusText = "Unknown";

//                 if (ordStatus == OrdStatus.PENDING_NEW) 
//                 {
//                     statusText = "PendingNew"; 
//                     Console.ForegroundColor = ConsoleColor.Cyan;
//                     Console.WriteLine($"[5.a PASSED] PENDING NEW received for {msg.ClOrdID}");
//                 }
//                 else if (ordStatus == OrdStatus.FILLED) 
//                 {
//                     statusText = "Filled";
//                     Console.ForegroundColor = ConsoleColor.Green;
//                     Console.WriteLine($"[5.b PASSED] FILLED received! Price: {msg.AvgPx} for {msg.ClOrdID}");
//                 }
                
//                 Console.ResetColor();

//                 var update = new 
//                 { 
//                     ClOrdID = msg.ClOrdID.Value, 
//                     Status = statusText,
//                     Price = msg.IsSetAvgPx() ? msg.AvgPx.Value : 0
//                 };
                
//                 // FIX 2: Check for null ('?') and use 'RedisChannel.Literal' (Silences CS0618)
//                 if (_pub != null)
//                 {
//                     string json = JsonConvert.SerializeObject(update);
//                     _pub.PublishAsync(RedisChannel.Literal("trade_updates"), json);
//                 }
//             }
//             catch (Exception ex) { Console.WriteLine($"[ERROR] {ex.Message}"); }
//         }
//     }
// }
 


using QuickFix;
using QuickFix.Fields;
using System;
using QuickFix.FIX44; 
using StackExchange.Redis;
using Newtonsoft.Json;
using Jetfyx.FixGateway.Models;
using System.Collections.Concurrent;

namespace Jetfyx.FixGateway
{
    // ====================================================================
    // DATA MODEL: Synthetic Stop Protection (for Client-side SL/TP)
    // ====================================================================
    public class SyntheticProtection
    {
        public string OrigClOrdID { get; set; } = "";
        public string Symbol { get; set; } = "";
        public char OpenSide { get; set; }  // 'B' for Buy, 'S' for Sell
        public decimal OpenQuantity { get; set; }
        public decimal StopLoss { get; set; }
        public decimal TakeProfit { get; set; }
        public DateTime CreatedAt { get; set; }
    }

    public class FixApplication : MessageCracker, IApplication
    {
        private ConnectionMultiplexer? _redis;
        private ISubscriber? _pub;
        private SessionID? _tradeSessionID;
        
        // ====================================================================
        // SYNTHETIC STOP ENGINE: Dynamic watchlist by symbol
        // ====================================================================
        private readonly ConcurrentDictionary<string, ConcurrentBag<SyntheticProtection>> _watchListBySymbol = 
            new ConcurrentDictionary<string, ConcurrentBag<SyntheticProtection>>(); 

        public void OnCreate(SessionID sessionID) 
        { 
            try 
            {
                if (_redis == null || !_redis.IsConnected)
                {
                    _redis = ConnectionMultiplexer.Connect("localhost,password=JetFyx2026,abortConnect=false");
                    _pub = _redis.GetSubscriber();
                    Console.WriteLine("[REDIS] Connected successfully.");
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
                // --- THE MASTER PRODUCTION LIST (ALL 64 SYMBOLS) ---
                var symbolList = new List<string>
                {
                    // 1. FX MAJORS
                    "EURUSD", "USDJPY", "GBPUSD", "USDCHF", "AUDUSD", "NZDUSD", "USDCAD",

                    // 2. FX MINORS
                    "AUDCAD", "AUDCHF", "AUDJPY", "CADCHF", "CADJPY", "CHFJPY",
                    "EURAUD", "EURCAD", "EURCHF", "EURGBP", "EURJPY", "EURNZD", "GBPAUD",
                    "GBPCAD", "GBPCHF", "GBPJPY", "GBPNZD", "NZDCAD", "NZDCHF", "NZDJPY",

                    // 3. FX EXOTICS
                    "USDCZK", "USDDKK", "USDHKD", "USDHUF", "USDMXN", "USDNOK",
                    "USDPLN", "USDSGD", "USDSEK", "USDZAR",

                    // 4. METALS
                    "XAUUSD", "XAGUSD",

                    // 5. ENERGIES (OIL)
                    "WTI", "BRENT",

                    // 6. INDICES
                    "AUS200", "ESP35", "FRA40", "GER30",
                    "JP225", "UK100", "US30", 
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

                    // Bid + Ask
                    var entryTypes = new MarketDataRequest.NoMDEntryTypesGroup();
                    entryTypes.Set(new MDEntryType('0'));
                    mdReq.AddGroup(entryTypes);
                    entryTypes.Set(new MDEntryType('1'));
                    mdReq.AddGroup(entryTypes);

                    // Symbol
                    var symGroup = new MarketDataRequest.NoRelatedSymGroup();
                    symGroup.Set(new Symbol(symbol));
                    mdReq.AddGroup(symGroup);

                    // Send
                    Session.SendToTarget(mdReq, sessionID);

                    // 20ms delay is enough to prevent a network spike, but fast enough to finish in 1 second
                    System.Threading.Thread.Sleep(20);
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
            // [DEBUG] Print exactly what arrived
            Console.WriteLine($"[ROUTER] Processing: {req.RequestType.ToUpper()} | Symbol: {req.Symbol} | SL: {req.StopLoss} | TP: {req.TakeProfit}");

            switch (req.RequestType.ToUpper())
            {
                case "NEW":
                    SendOrder(req);
                    break;
                case "MODIFYSLTP":
                    SendBracketOrders(req);
                    break;
                case "CANCEL":
                    CancelOrder(req);
                    break;
                default:
                    Console.WriteLine($"[WARN] Unknown Request Type: {req.RequestType}");
                    SendOrder(req);
                    break;
            }
        }

        // ====================================================================
        // TYPE A & B: SEND ENTRY ORDER (with optional bracket)
        // ====================================================================
        public void SendOrder(JetFyxOrderRequest req)
        {
            if (_tradeSessionID == null) 
            {
                Console.WriteLine("[ERROR] No Trade Session connected! Wait for LOGON.");
                return;
            }

            // Determine Order Type
            char ordType = req.OrderType.ToUpper() switch
            {
                "MARKET" => OrdType.MARKET,
                "LIMIT" => OrdType.LIMIT,
                "STOP" => OrdType.STOP,
                _ => OrdType.MARKET
            };

            // Determine Time In Force
            char tif = req.TimeInForce.ToUpper() switch
            {
                "IOC" => QuickFix.Fields.TimeInForce.IMMEDIATE_OR_CANCEL,
                "GTC" => QuickFix.Fields.TimeInForce.GOOD_TILL_CANCEL,
                "FOK" => QuickFix.Fields.TimeInForce.FILL_OR_KILL,
                _ => QuickFix.Fields.TimeInForce.IMMEDIATE_OR_CANCEL
            };

            // Build the order
            var order = new NewOrderSingle(
                new ClOrdID(req.ClOrdID),
                new Symbol(req.Symbol),
                new Side(req.Side == "Buy" ? Side.BUY : Side.SELL),
                new TransactTime(DateTime.UtcNow),
                new OrdType(ordType)
            );

            order.SetField(new OrderQty(req.Quantity));
            order.SetField(new QuickFix.Fields.TimeInForce(tif));

            // Add Price for Limit orders
            if (ordType == OrdType.LIMIT && req.Price > 0)
            {
                order.SetField(new Price(req.Price));
            }

            // Add Stop Price for Stop orders
            if (ordType == OrdType.STOP && req.Price > 0)
            {
                order.SetField(new StopPx(req.Price));
            }

            // Send Entry Order
            Session.SendToTarget(order, _tradeSessionID);
            Console.WriteLine($"[SENT] {req.OrderType} {req.Side} {req.Symbol} Qty={req.Quantity} ID={req.ClOrdID}");

            // ============================================================
            // TYPE B: If SL/TP provided, send bracket orders immediately
            // ============================================================
            if (req.StopLoss > 0 || req.TakeProfit > 0)
            {
                Console.WriteLine($"[BRACKET] SL/TP provided, sending bracket orders...");
                SendBracketOrders(req);
            }
        }

        // ====================================================================
        // SYNTHETIC STOP ENGINE: Add order to watchlist
        // ====================================================================
        private void AddToWatchlist(JetFyxOrderRequest req)
        {
            if (req.StopLoss == 0 && req.TakeProfit == 0)
            {
                Console.WriteLine($"[WATCHDOG] Skipping {req.ClOrdID} - no SL/TP configured");
                return;
            }

            var protection = new SyntheticProtection
            {
                OrigClOrdID = req.OrigClOrdID ?? req.ClOrdID,
                Symbol = req.Symbol,
                OpenSide = req.Side == "Buy" ? 'B' : 'S',
                OpenQuantity = req.Quantity,
                StopLoss = req.StopLoss,
                TakeProfit = req.TakeProfit,
                CreatedAt = DateTime.UtcNow
            };

            // Get or create the bag for this symbol
            var bag = _watchListBySymbol.AddOrUpdate(
                req.Symbol,
                new ConcurrentBag<SyntheticProtection> { protection },
                (key, existingBag) => 
                {
                    existingBag.Add(protection);
                    return existingBag;
                }
            );

            Console.ForegroundColor = ConsoleColor.Yellow;
            Console.WriteLine($"[WATCHDOG] ✓ Added {req.Symbol}: {req.Side} {req.Quantity} | SL={req.StopLoss} | TP={req.TakeProfit}");
            Console.ResetColor();
        }

        // ====================================================================
        // SYNTHETIC STOP ENGINE: Trigger close when SL/TP hit
        // ====================================================================
        private void CheckAndTriggerStops(string symbol, decimal bid, decimal ask)
        {
            // If no watches for this symbol, skip
            if (!_watchListBySymbol.TryGetValue(symbol, out var watchedOrders))
                return;

            var ordersToRemove = new List<SyntheticProtection>();

            foreach (var order in watchedOrders)
            {
                bool triggerClosing = false;
                string triggerReason = "";

                // ================================================================
                // LOGIC: Check if SL or TP is breached
                // ================================================================
                if (order.OpenSide == 'B') // BUY position
                {
                    // Stop Loss: If BID drops to SL level, close at market
                    if (order.StopLoss > 0 && bid <= order.StopLoss)
                    {
                        triggerClosing = true;
                        triggerReason = $"STOP LOSS triggered (Bid {bid} <= SL {order.StopLoss})";
                    }
                    // Take Profit: If BID rises to TP level, close at market
                    else if (order.TakeProfit > 0 && bid >= order.TakeProfit)
                    {
                        triggerClosing = true;
                        triggerReason = $"TAKE PROFIT triggered (Bid {bid} >= TP {order.TakeProfit})";
                    }
                }
                else if (order.OpenSide == 'S') // SELL position
                {
                    // Stop Loss: If ASK rises to SL level, close at market
                    if (order.StopLoss > 0 && ask >= order.StopLoss)
                    {
                        triggerClosing = true;
                        triggerReason = $"STOP LOSS triggered (Ask {ask} >= SL {order.StopLoss})";
                    }
                    // Take Profit: If ASK drops to TP level, close at market
                    else if (order.TakeProfit > 0 && ask <= order.TakeProfit)
                    {
                        triggerClosing = true;
                        triggerReason = $"TAKE PROFIT triggered (Ask {ask} <= TP {order.TakeProfit})";
                    }
                }

                // ================================================================
                // ACTION: Send market close order if triggered
                // ================================================================
                if (triggerClosing)
                {
                    Console.ForegroundColor = ConsoleColor.Red;
                    Console.WriteLine($"[WATCHDOG] {triggerReason} - Sending CLOSE order for {order.OrigClOrdID}");
                    Console.ResetColor();

                    // Send market close order (opposite side)
                    var closeOrder = new JetFyxOrderRequest
                    {
                        ClOrdID = "CLOSE_" + order.OrigClOrdID + "_" + DateTime.Now.Ticks,
                        OrigClOrdID = order.OrigClOrdID,
                        Symbol = order.Symbol,
                        Side = order.OpenSide == 'B' ? "Sell" : "Buy",  // Opposite of entry
                        Quantity = order.OpenQuantity,
                        OrderType = "MARKET",
                        TimeInForce = "IOC",
                        Price = 0,
                        StopLoss = 0,
                        TakeProfit = 0,
                        RequestType = "NEW"
                    };

                    SendOrder(closeOrder);
                    ordersToRemove.Add(order);  // Mark for removal after closing
                }
            }

            // Remove triggered orders from watchlist
            foreach (var order in ordersToRemove)
            {
                watchedOrders = new ConcurrentBag<SyntheticProtection>
                (
                    watchedOrders.Where(o => o.OrigClOrdID != order.OrigClOrdID)
                );
                _watchListBySymbol[symbol] = watchedOrders;
            }
        }

        // ====================================================================
        // SYNTHETIC STOP ENGINE: Register SL/TP for client-side monitoring
        // ====================================================================
        public void SendBracketOrders(JetFyxOrderRequest req)
        {
            Console.WriteLine($"[WATCHDOG] Registering {req.Symbol} for synthetic SL/TP protection...");
            
            // ================================================================
            // IMPORTANT: OneZero does NOT support STOP orders via FIX.
            // We use CLIENT-SIDE monitoring instead (Synthetic Stop Engine).
            // The watchdog monitors live prices and sends Market close orders
            // when SL or TP thresholds are breached.
            // ================================================================
            AddToWatchlist(req);
            
            Console.WriteLine($"[WATCHDOG] ✓ Protection activated for {req.Symbol} | SL={req.StopLoss} | TP={req.TakeProfit}");
        }




        

        // ====================================================================
        // CANCEL ORDER
        // ====================================================================
        public void CancelOrder(JetFyxOrderRequest req)
        {
            if (_tradeSessionID == null) 
            {
                Console.WriteLine("[ERROR] No Trade Session connected!");
                return;
            }

            var cancelReq = new OrderCancelRequest(
                new OrigClOrdID(req.OrigClOrdID),
                new ClOrdID(req.ClOrdID),
                new Symbol(req.Symbol),
                new Side(req.Side == "Buy" ? Side.BUY : Side.SELL),
                new TransactTime(DateTime.UtcNow)
            );

            cancelReq.SetField(new OrderQty(req.Quantity));

            Session.SendToTarget(cancelReq, _tradeSessionID);
            Console.WriteLine($"[CANCEL SENT] {req.Symbol} OrigID={req.OrigClOrdID}");
        }

        public void OnMessage(ExecutionReport msg, SessionID sessionID)
        {
            try
            {
                char ordStatus = msg.OrdStatus.Value;
                string statusText = "Unknown";
                string extraInfo = "";

                // --- TEST CASE 5.a: PENDING NEW ---
                if (ordStatus == OrdStatus.PENDING_NEW) 
                {
                    statusText = "PendingNew"; 
                    Console.ForegroundColor = ConsoleColor.Cyan;
                    Console.WriteLine($"[5.a PASSED] PENDING NEW received for {msg.ClOrdID}");
                }
                // --- TEST CASE 5.b: FILLED ---
                else if (ordStatus == OrdStatus.FILLED) 
                {
                    statusText = "Filled";
                    Console.ForegroundColor = ConsoleColor.Green;
                    Console.WriteLine($"[5.b PASSED] FILLED received! Price: {msg.AvgPx} for {msg.ClOrdID}");
                }
                // --- NEW: CATCH REJECTIONS ---
                else if (ordStatus == OrdStatus.REJECTED)
                {
                    statusText = "Rejected";
                    extraInfo = msg.IsSetText() ? msg.Text.Value : "No Reason";
                    Console.ForegroundColor = ConsoleColor.Red;
                    Console.WriteLine($"[REJECTED] The Bank rejected the trade! Reason: {extraInfo}");
                }
                // --- NEW: CATCH ANYTHING ELSE ---
                else
                {
                    statusText = "Other";
                    Console.ForegroundColor = ConsoleColor.Yellow;
                    Console.WriteLine($"[STATUS UPDATE] OrdStatus: {ordStatus} (See FIX Specs for details)");
                }
                
                Console.ResetColor();

                var update = new 
                { 
                    ClOrdID = msg.ClOrdID.Value, 
                    Status = statusText,
                    Price = msg.IsSetAvgPx() ? msg.AvgPx.Value : 0,
                    Reason = extraInfo
                };
                
                if (_pub != null)
                {
                    string json = JsonConvert.SerializeObject(update);
                    _pub.PublishAsync(RedisChannel.Literal("trade_stream"), json);
                }
            }
            catch (Exception ex) { Console.WriteLine($"[ERROR] {ex.Message}"); }
        }

        // ====================================================================
        // MARKET DATA HANDLERS
        // ====================================================================
        public void OnMessage(MarketDataSnapshotFullRefresh msg, SessionID sessionID)
        {
            try
            {
                string symbol = msg.Symbol.Value;
                
                // Variables to hold the data
                decimal bid = 0;
                decimal ask = 0;
                decimal bidVol = 0;
                decimal askVol = 0;

                // --- 1. EXTRACT DATA (Safely Loop through Group) ---
                int entryCount = msg.NoMDEntries.Value;
                var group = new QuickFix.FIX44.MarketDataSnapshotFullRefresh.NoMDEntriesGroup();

                for (int i = 1; i <= entryCount; i++)
                {
                    msg.GetGroup(i, group); // Get the specific entry
                    
                    // Check Entry Type: '0'=Bid, '1'=Ask
                    char type = group.MDEntryType.Value;

                    if (type == '0') // BID
                    {
                        bid = group.MDEntryPx.Value;
                        if (group.IsSetMDEntrySize()) 
                            bidVol = group.MDEntrySize.Value;
                    }
                    else if (type == '1') // ASK
                    {
                        ask = group.MDEntryPx.Value;
                        if (group.IsSetMDEntrySize()) 
                            askVol = group.MDEntrySize.Value;
                    }
                }

                // --- 2. SYNTHETIC STOP ENGINE: Check watched orders ---
                CheckAndTriggerStops(symbol, bid, ask);

                // --- 3. PREPARE JSON DATA ---
                var pricePayload = new
                {
                    Symbol = symbol,
                    Bid = bid,
                    Ask = ask,
                    Timestamp = DateTime.UtcNow,
                    BidVol = bidVol,
                    AskVol = askVol
                };

                string json = JsonConvert.SerializeObject(pricePayload);

                // --- 4. PUBLISH TO REDIS ---
                if (_pub != null)
                {
                    _pub.Publish(RedisChannel.Literal($"quotes.{symbol}"), json);
                    Console.WriteLine($"[PUB] {json}");
                }
                else
                {
                    Console.WriteLine($"[NO REDIS] {json}");
                }
            }
            catch (Exception ex)
            {
                Console.WriteLine($"[ERROR] Processing Price: {ex.Message}");
            }
        }

        public void OnMessage(MarketDataRequestReject msg, SessionID sessionID)
        {
            string reason = msg.IsSetText() ? msg.Text.Value : "Unknown Reason";
            Console.WriteLine($"[REJECT] Market data request rejected: {reason}");
        }

        public void OnMessage(QuoteCancel msg, SessionID sessionID)
        {
            string qid = msg.IsSetQuoteID() ? msg.QuoteID.Value : "UnknownID";
            Console.WriteLine($"[QUOTE CANCEL] Server cancelled QuoteID: {qid}");
        }
    }
}
