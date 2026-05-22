import pandas as pd
from sqlalchemy import create_engine, text
from urllib.parse import quote_plus

def verify_reverse_processing():
    """Verify that the reverse processing worked correctly"""
    
    params = quote_plus(
        "DRIVER="
        "SERVER="
        "DATABASE="
        "UID="
        "PWD="
        "TrustServerCertificate="
        "Encrypt="
    )

    engine = create_engine(
        f"mssql+pyodbc:///?odbc_connect={params}",
        fast_executemany=True
    )

    def fetch_df(conn, sql):
        result = conn.execute(text(sql))
        return pd.DataFrame(result.fetchall(), columns=result.keys())

    print("🔍 VERIFYING REVERSE PROCESSING RESULTS")
    print("=" * 80)

    with engine.begin() as conn:
        # Verify PRODUCT table
        print("\n📦 VERIFYING PRODUCT TABLE...")
        product_verify = fetch_df(conn, """
            SELECT TOP 10 
                Product_ID,
                Product_Group_ID,
                Product_Group_Name
            FROM dbo.PRODUCT 
            WHERE Product_Group_Name IS NOT NULL
        """)
        print("🔍 Product table sample (with decoded names):")
        print(product_verify.to_string(index=False))

        # Verify LOCATION table
        print("\n📦 VERIFYING LOCATION TABLE...")
        location_verify = fetch_df(conn, """
            SELECT TOP 10 
                Location_ID,
                Latitude,
                Longitude,
                Responsible_Person_Name_General_Region
            FROM dbo.LOCATION 
            WHERE Latitude IS NOT NULL OR Longitude IS NOT NULL
        """)
        print("🔍 Location table sample (with geo data):")
        print(location_verify.to_string(index=False))

        # Count updates
        print("\n📊 UPDATE COUNTS:")
        product_count = fetch_df(conn, "SELECT COUNT(*) as count FROM dbo.PRODUCT WHERE Product_Group_Name IS NOT NULL").iloc[0]['count']
        location_count = fetch_df(conn, "SELECT COUNT(*) as count FROM dbo.LOCATION WHERE Latitude IS NOT NULL").iloc[0]['count']
        
        print(f"✅ PRODUCT records with group names: {product_count}")
        print(f"✅ LOCATION records with coordinates: {location_count}")

    engine.dispose()
    print("\n🎉 Verification completed!")
    print("=" * 80)

if __name__ == "__main__":
    verify_reverse_processing()