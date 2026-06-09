# setup.py
import shutil
import subprocess
import sys
from pathlib import Path

def criar_pastas():
    print("1️⃣ Etapa: Verificando e criando diretórios necessários...")
    pastas = [
        '../../dados/bronze',
        '../../dados/ouro',
        '../..dados/prata',
        '../../dados/quarentena',
        '../../dados/raw',
    ]
    
    for pasta in pastas:
        caminho = Path(pasta)
        caminho.mkdir(parents=True, exist_ok=True)
        print(f"   ✅ Pasta garantida: {caminho}")

def copiar_templates():
    print("\n2️⃣ Etapa: Copiando arquivos de template...")
    origem = Path("../../dados/gerado/templates")

    destino = Path("../../dados/gerado")
    print (origem) 
    print(destino)

    if not origem.exists():
        print(f"   ⚠️ Alerta: A pasta de origem dos templates não foi encontrada em: {origem}")
        return
        
    # Garante que o destino existe antes de copiar
    destino.mkdir(parents=True, exist_ok=True)
    
    # Copia os arquivos da pasta template para a pasta gerado
    for arquivo in origem.iterdir():
        if arquivo.is_file():
            shutil.copy(arquivo, destino)
            print(f"   ➡️ Arquivo '{arquivo.name}' copiado para '{destino}'")

def executar_scripts_internos():
    print("\n3️⃣ Etapa: Executando scripts de geração e conversão de dados...")
    
    script_gerador = Path("../../src/geracao_dados/gerador_dados_omnibox.py")
    script_conversor = Path("../../src/geracao_dados/converte_parquet_raw.py")
    
    # Executando o Gerador de Dados
    if script_gerador.exists():
        print(f"   🚀 Executando {script_gerador.name}...")
        try:
            # sys.executable garante o uso do ambiente virtual do Poetry ativo
            subprocess.run([sys.executable, str(script_gerador)], check=True)
            print("   ✅ Gerador de dados executado com sucesso.")
        except subprocess.CalledProcessError as e:
            print(f"   ❌ Erro crítico ao executar o gerador: {e}")
            return  # Interrompe o processo se o primeiro script falhar
    else:
        print(f"   ❌ Erro: Script gerador não encontrado em {script_gerador}")
        return

    # Executando o Conversor Parquet
    if script_conversor.exists():
        print(f"   🚀 Executando {script_conversor.name}...")
        try:
            subprocess.run([sys.executable, str(script_conversor)], check=True)
            print("   ✅ Conversor Parquet executado com sucesso.")
        except subprocess.CalledProcessError as e:
            print(f"   ❌ Erro crítico ao executar o conversor: {e}")
    else:
        print(f"   ❌ Erro: Script conversor não encontrado em {script_conversor}")

if __name__ == "__main__":
    print("=======================================================")
    print("⚙️  Iniciando Setup e Inicialização do Projeto Omnibox ⚙️")
    print("=======================================================")
    
    criar_pastas()
    copiar_templates()
    executar_scripts_internos()
    
    print("\n✨ Tudo pronto! O ambiente foi configurado e os dados iniciais foram gerados com sucesso.")
    print("=======================================================")