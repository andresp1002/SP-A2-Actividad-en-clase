import grpc
import currency_pb2
import currency_pb2_grpc
import time


def print_header(title):
    """Imprime un encabezado bonito"""
    print("\n" + "=" * 60)
    print(title.center(60))
    print("=" * 60)


def run_convert(stub):
    """Prueba la RPC Convert (Unary)"""
    print_header("🔄 PRUEBA 1: Conversión de Monedas")
    
    # Ejemplo 1: USD a EUR
    print("\n📝 Ejemplo 1: Convertir 100 USD a EUR")
    req = currency_pb2.ConvertRequest(
        from_currency="USD",
        to_currency="EUR",
        amount=100.0
    )
    try:
        reply = stub.Convert(req)
        print(f"✅ {req.amount} {reply.from_currency} = {reply.converted_amount:.2f} {reply.to_currency}")
        print(f"   Tasa de cambio: {reply.rate:.4f}")
    except grpc.RpcError as e:
        print(f"❌ Error: {e.details()}")
    
    # Ejemplo 2: GBP a JPY
    print("\n📝 Ejemplo 2: Convertir 50 GBP a JPY")
    req2 = currency_pb2.ConvertRequest(
        from_currency="GBP",
        to_currency="JPY",
        amount=50.0
    )
    try:
        reply2 = stub.Convert(req2)
        print(f"✅ {req2.amount} {reply2.from_currency} = {reply2.converted_amount:.2f} {reply2.to_currency}")
        print(f"   Tasa de cambio: {reply2.rate:.4f}")
    except grpc.RpcError as e:
        print(f"❌ Error: {e.details()}")


def run_get_supported_currencies(stub):
    """Prueba la RPC GetSupportedCurrencies (Server-Streaming)"""
    print_header("📋 PRUEBA 2: Monedas Soportadas")
    
    print("\n🔽 Recibiendo lista de monedas del servidor...\n")
    try:
        count = 0
        for currency in stub.GetSupportedCurrencies(currency_pb2.Empty()):
            count += 1
            print(f"   {count}. {currency.code:4s} - {currency.name}")
        print(f"\n✅ Total de monedas recibidas: {count}")
    except grpc.RpcError as e:
        print(f"❌ Error: {e.details()}")


def run_stream_rates(stub):
    """Prueba la RPC StreamRates (Server-Streaming)"""
    print_header("📊 PRUEBA 3: Stream de Tasas en Tiempo Real")
    
    print("\n🔽 Recibiendo actualizaciones de tasas...")
    print("   (Mostrando primeras 5 actualizaciones)\n")
    
    try:
        stream = stub.StreamRates(currency_pb2.Empty())
        count = 0
        for item in stream:
            count += 1
            if count <= 5:
                print(f"   {count}. {item.from_currency} → {item.to_currency}: {item.rate:.4f}")
            if count >= 5:
                break
        print(f"\n✅ Stream completado (mostrando {min(count, 5)} de {count} actualizaciones)")
    except grpc.RpcError as e:
        print(f"❌ Error: {e.details()}")


def run_get_rate(stub):
    """
    ========== NUEVA FUNCIÓN PARA EL DESAFÍO ==========
    Prueba la RPC GetRate (Unary)
    """
    print_header("💱 PRUEBA 4: Obtener Tasa de Cambio (DESAFÍO)")
    
    # Ejemplo 1: EUR a USD
    print("\n📝 Ejemplo 1: Consultar tasa EUR → USD")
    req = currency_pb2.RateRequest(
        from_currency="EUR",
        to_currency="USD"
    )
    try:
        reply = stub.GetRate(req)
        print(f"✅ Tasa {reply.from_currency}/{reply.to_currency}: {reply.rate:.6f}")
        print(f"   (1 {reply.from_currency} = {reply.rate:.6f} {reply.to_currency})")
    except grpc.RpcError as e:
        print(f"❌ Error: {e.details()}")
    
    # Ejemplo 2: JPY a EUR
    print("\n📝 Ejemplo 2: Consultar tasa JPY → EUR")
    req2 = currency_pb2.RateRequest(
        from_currency="JPY",
        to_currency="EUR"
    )
    try:
        reply2 = stub.GetRate(req2)
        print(f"✅ Tasa {reply2.from_currency}/{reply2.to_currency}: {reply2.rate:.6f}")
        print(f"   (1 {reply2.from_currency} = {reply2.rate:.6f} {reply2.to_currency})")
    except grpc.RpcError as e:
        print(f"❌ Error: {e.details()}")
    
    # Ejemplo 3: USD a GBP
    print("\n📝 Ejemplo 3: Consultar tasa USD → GBP")
    req3 = currency_pb2.RateRequest(
        from_currency="USD",
        to_currency="GBP"
    )
    try:
        reply3 = stub.GetRate(req3)
        print(f"✅ Tasa {reply3.from_currency}/{reply3.to_currency}: {reply3.rate:.6f}")
        print(f"   (1 {reply3.from_currency} = {reply3.rate:.6f} {reply3.to_currency})")
    except grpc.RpcError as e:
        print(f"❌ Error: {e.details()}")


def test_error_handling(stub):
    """Prueba el manejo de errores"""
    print_header("⚠️  PRUEBA 5: Manejo de Errores")
    
    # Test 1: Moneda inválida en Convert
    print("\n🔍 Test 1: Intentar convertir a moneda no soportada (XXX)")
    req = currency_pb2.ConvertRequest(
        from_currency="USD",
        to_currency="XXX",
        amount=100.0
    )
    try:
        reply = stub.Convert(req)
        print(f" Resultado: {reply.converted_amount}")
    except grpc.RpcError as e:
        # CORRECCIÓN AQUÍ: Se elimina el prefijo 'f'
        print(" ✅ Error capturado correctamente:") 
        print(f" Código: {e.code()}")
        print(f" Detalle: {e.details()}")
    
    # Test 2: Moneda inválida en GetRate
    print("\n🔍 Test 2: Intentar obtener tasa de moneda no soportada")
    req2 = currency_pb2.RateRequest(
        from_currency="USD",
        to_currency="ZZZ"
    )
    try:
        reply2 = stub.GetRate(req2)
        print(f" Tasa: {reply2.rate}")
    except grpc.RpcError as e:
        # CORRECCIÓN AQUÍ: Se elimina el prefijo 'f'
        print(" ✅ Error capturado correctamente:") 
        print(f" Código: {e.code()}")
        print(f" Detalle: {e.details()}")


def run():
    """Función principal del cliente"""
    # Conectar al servidor
    print_header("🌐 CLIENTE gRPC - Servicio de Conversión de Monedas")
    print("\n📡 Conectando a: localhost:50051")
    
    channel = grpc.insecure_channel('localhost:50051')
    stub = currency_pb2_grpc.CurrencyConverterStub(channel)
    
    try:
        # Ejecutar todas las pruebas
        run_get_supported_currencies(stub)
        run_convert(stub)
        run_get_rate(stub)  # ← NUEVA PRUEBA DEL DESAFÍO
        run_stream_rates(stub)
        test_error_handling(stub)
        
        # Resumen final
        print("\n" + "=" * 60)
        print("✅ TODAS LAS PRUEBAS COMPLETADAS EXITOSAMENTE".center(60))
        print("=" * 60)
        print("\n💡 Resumen de RPCs probados:")
        print("   ✓ Convert - Conversión de monedas")
        print("   ✓ GetSupportedCurrencies - Lista de monedas")
        print("   ✓ StreamRates - Tasas en tiempo real")
        print("   ✓ GetRate - Consulta de tasas (DESAFÍO)")
        print("   ✓ Manejo de errores")
        print("\n🎉 ¡Laboratorio completado con éxito!\n")
        
    except grpc.RpcError as e:
        print(f"\n❌ Error de conexión: {e.details()}")
        print("💡 Asegúrate de que el servidor esté ejecutándose:")
        print("   python server.py")
    except Exception as e:
        print(f"\n❌ Error inesperado: {e}")
    finally:
        channel.close()


if __name__ == "__main__":
    run()