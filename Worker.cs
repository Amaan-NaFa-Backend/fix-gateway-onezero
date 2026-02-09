// using Microsoft.Extensions.Hosting;
// using QuickFix;
// using QuickFix.Transport;
// using System.Threading;
// using System.Threading.Tasks;
// using QuickFix.Store;
// using QuickFix.Logger;
// using System.Collections.Generic;

// namespace Jetfyx.FixGateway
// {
//     public class Worker : BackgroundService
//     {
//         // 1. Keep a list of active sessions so we can stop them later
//         private readonly List<SocketInitiator> _initiators = new List<SocketInitiator>();

//         protected override Task ExecuteAsync(CancellationToken stoppingToken)
//         {
//             var app = new FixApplication();

//             // 2. Start Sessions and add to our list
//             StartFixSession("FixConfig/quote.cfg", app);
//            // StartFixSession("FixConfig/trade.cfg", app);

//             // 3. Wait here until Ctrl+C is pressed
//             while (!stoppingToken.IsCancellationRequested)
//             {
//                 Thread.Sleep(1000);
//             }

//             // 4. CLEAN SHUTDOWN (This runs when you press Ctrl+C)
//             Console.WriteLine("--> [SYSTEM] Shutdown Signal Received! Sending Logout (35=5)...");
//             foreach (var initiator in _initiators)
//             {
//                 try
//                 {
//                     if (initiator != null)
//                     {
//                         initiator.Stop(); // This sends the FIX Logout message
//                     }
//                 }
//                 catch(Exception ex)
//                 {
//                     Console.WriteLine($"Error stopping initiator: {ex.Message}");
//                 }
//             }
//             Console.WriteLine("--> [SYSTEM] Logout.");

//             return Task.CompletedTask;
//         }

//         private void StartFixSession(string configPath, FixApplication app)
//         {
//             try
//             {
//                 var settings = new SessionSettings(configPath);
//                 var storeFactory = new FileStoreFactory(settings);
//                 var logFactory = new FileLogFactory(settings);
//                 var initiator = new SocketInitiator(app, storeFactory, settings, logFactory);

//                 initiator.Start();

//                 // Add to list so we can stop it later
//                 _initiators.Add(initiator);
//             }
//             catch (Exception ex)
//             {
//                 Console.WriteLine($"[ERROR] Failed to start session {configPath}: {ex.Message}");
//             }
//         }
//     }
// }








using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using System;
using System.Threading;
using System.Threading.Tasks;
using System.Collections.Generic;
using Microsoft.Extensions.Configuration;
using QuickFix;
using QuickFix.Transport;
using QuickFix.Store;  
using QuickFix.Logger; // <--- THE MISSING PIECE from your old code!
using Jetfyx.FixGateway.Messaging;
using Jetfyx.FixGateway;

namespace Jetfyx.FixGateway
{
    public class Worker : BackgroundService
    {
        private readonly List<SocketInitiator> _initiators = new List<SocketInitiator>();
        private readonly FixApplication _app;
        private readonly StreamOrderListener _streamListener;
        private readonly IConfiguration _config;

        public Worker(IConfiguration config)
        {
            _config = config;
            _app = new FixApplication();
            _streamListener = new StreamOrderListener(_config, _app);
        }

        protected override Task ExecuteAsync(CancellationToken stoppingToken)
        {
            Console.WriteLine("[SYSTEM] Starting Services...");

            StartFixSession("FixConfig/quote.cfg", _app);
            StartFixSession("FixConfig/trade.cfg", _app); 

            Console.WriteLine("[SYSTEM] Starting Redis Streams consumer...");
            _streamListener.StartListening(stoppingToken);

            Console.WriteLine("[SYSTEM] Gateway Running. Waiting for orders...");

            var tcs = new TaskCompletionSource();
            stoppingToken.Register(() => tcs.SetResult());
            return tcs.Task;
        }

        public override Task StopAsync(CancellationToken cancellationToken)
        {
            Console.WriteLine("[SYSTEM] Stopping...");
            foreach (var i in _initiators) i?.Stop();
            return base.StopAsync(cancellationToken);
        }

        private void StartFixSession(string configPath, FixApplication app)
        {
            try
            {
                if (!System.IO.File.Exists(configPath))
                {
                    Console.WriteLine($"[ERROR] Config missing: {configPath}");
                    return;
                }

                var settings = new SessionSettings(configPath);
                
                // 1. Store Factory (For Sequence Numbers)
                var storeFactory = new FileStoreFactory(settings);
                
                // 2. Log Factory (Restored to fix Ambiguity Error)
                // This writes to a file, so your screen remains CLEAN.
                var logFactory = new FileLogFactory(settings);

                // 3. Create Initiator with 4 arguments (Matches your version perfectly)
                var initiator = new SocketInitiator(
                    app, 
                    storeFactory, 
                    settings, 
                    logFactory
                );

                initiator.Start();
                _initiators.Add(initiator);
            }
            catch (Exception ex)
            {
                Console.WriteLine($"[CRITICAL] Failed to start {configPath}: {ex.Message}");
            }
        }
    }
}

 
