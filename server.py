import time
from concurrent import futures
import grpc
import currency_pb2
import currency_pb2_grpc

# Tasas simuladas: map[from][to] = rate (1 unit of from = rate units of to)
SIMULATED_RATES = {
    "USD": {"EUR": 0.92, "GBP": 0.78, "JPY": 149.50, "USD": 1.0},
    "EUR": {"USD": 1.087, "GBP": 0.85, "JPY": 162.5, "EUR": 1.0},
    "GBP": {"USD": 1.28, "EUR": 1.17, "JPY": 191.36, "GBP": 1.0},
    "JPY": {"USD": 0.0067, "EUR": 0.0062, "GBP": 0.0052, "JPY": 1.0},
}

SUPPORTED = [
    ("USD", "United States Dollar"),
    ("EUR", "Euro"),
    ("GBP", "British Pound"),
    ("JPY", "Japanese Yen"),
]


class CurrencyConverterServicer(currency_pb2_grpc.CurrencyConverterServicer):
    
    def Convert(self, request, context):
        """
        RPC Unary: Convierte una cantidad entre dos monedas
        """
        from_c = request.from_currency.upper()
        to_c = request.to_currency.upper()
        amt = request.amount
        
        print(f"[Convert] Solicitud: {amt} {from_c} -> {to_c}")
        
        # Buscar la tasa de cambio
        rate = None
        if from_c in SIMULATED_RATES and to_c in SIMULATED_RATES[from_c]:
            rate = SIMULATED_RATES[from_c][to_c]
        elif to_c in SIMULATED_RATES and from_c in SIMULATED_RATES[to_c]:
            # Invertir la tasa si está almacenada al revés
            rate = 1.0 / SIMULATED_RATES[to_c][from_c]
        else:
            context.set_code(grpc.StatusCode.NOT_FOUND)
            context.set_details(f"Tasa no encontrada para {from_c} -> {to_c}")
            # CORRECCIÓN: Se elimina el prefijo 'f'
            print("[Convert] ❌ Error: Tasa no encontrada")
            return currency_pb2.ConvertReply()

        converted = amt * rate
        print(f"[Convert] ✅ Resultado: {converted:.2f} {to_c} (tasa: {rate:.4f})")
        
        return currency_pb2.ConvertReply(
            converted_amount=converted,
            rate=rate,
            from_currency=from_c,
            to_currency=to_c
        )

    def GetSupportedCurrencies(self, request, context):
        """
        RPC Server-Streaming: Envía la lista de monedas soportadas
        """
        print("[GetSupportedCurrencies] Enviando lista de monedas...")
        for code, name in SUPPORTED:
            yield currency_pb2.Currency(code=code, name=name)
            time.sleep(0.1)  # Simular latencia
        print("[GetSupportedCurrencies] ✅ Transmisión completada")

    def StreamRates(self, request, context):
        """
        RPC Server-Streaming: Envía actualizaciones periódicas de tasas
        """
        print("[StreamRates] Iniciando stream de tasas...")
        count = 0
        # Simula envíos periódicos de tasas (ejemplo didáctico)
        while context.is_active() and count < 20:  # Limitar a 20 updates
            for from_c, targets in SIMULATED_RATES.items():
                for to_c, rate in targets.items():
                    if from_c == to_c:
                        continue
                    reply = currency_pb2.ConvertReply(
                        converted_amount=rate,  # En este stream usamos como valor de tasa
                        rate=rate,
                        from_currency=from_c,
                        to_currency=to_c
                    )
                    yield reply
                    count += 1
                    time.sleep(0.5)  # Espera simulada
        print(f"[StreamRates] ✅ Stream finalizado ({count} updates enviados)")

    # ========== NUEVO MÉTODO PARA EL DESAFÍO ==========
    def GetRate(self, request, context):
        """
        RPC Unary: Obtiene solo la tasa de cambio entre dos monedas
        (sin convertir ninguna cantidad)
        """
        from_c = request.from_currency.upper()
        to_c = request.to_currency.upper()
        
        print(f"[GetRate] Solicitud de tasa: {from_c} -> {to_c}")
        
        # Buscar la tasa de cambio
        rate = None
        if from_c in SIMULATED_RATES and to_c in SIMULATED_RATES[from_c]:
            rate = SIMULATED_RATES[from_c][to_c]
        elif to_c in SIMULATED_RATES and from_c in SIMULATED_RATES[to_c]:
            # Invertir la tasa si está almacenada al revés
            rate = 1.0 / SIMULATED_RATES[to_c][from_c]
        else:
            context.set_code(grpc.StatusCode.NOT_FOUND)
            context.set_details(f"Tasa no encontrada para {from_c} -> {to_c}")
            # CORRECCIÓN: Se elimina el prefijo 'f'
            print("[GetRate] ❌ Error: Tasa no encontrada")
            return currency_pb2.RateReply()
        
        print(f"[GetRate] ✅ Tasa encontrada: {rate:.6f}")
        
        return currency_pb2.RateReply(
            rate=rate,
            from_currency=from_c,
            to_currency=to_c
        )


def serve():
    """Inicia el servidor gRPC"""
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    currency_pb2_grpc.add_CurrencyConverterServicer_to_server(
        CurrencyConverterServicer(), server
    )
    
    listen_addr = "[::]:50051"
    server.add_insecure_port(listen_addr)
    server.start()
    
    print("=" * 60)
    print("🚀 SERVIDOR gRPC - Servicio de Conversión de Monedas")
    print("=" * 60)
    print(f"📡 Escuchando en: {listen_addr}")
    print(f"📊 Monedas soportadas: {', '.join([code for code, _ in SUPPORTED])}")
    print("\n💡 RPCs disponibles:")
    print(" 1. Convert - Conversión de monedas (Unary)")
    print(" 2. GetSupportedCurrencies - Lista de monedas (Server-Streaming)")
    print(" 3. StreamRates - Tasas en tiempo real (Server-Streaming)")
    print(" 4. GetRate - Consultar tasa específica (Unary) [DESAFÍO]")
    print("\nPresiona Ctrl+C para detener")
    print("=" * 60 + "\n")
    
    try:
        server.wait_for_termination()
    except KeyboardInterrupt:
        print("\n🛑 Servidor detenido")
        server.stop(0)


if __name__ == "__main__":
    serve()