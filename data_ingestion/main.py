import logging
import traceback
import time
from datetime import datetime

from process_product_group import process_product_group
from process_product import process_product
from process_location import process_location
from process_product_location import process_product_location
from process_supplier import process_supplier
from process_inventory import process_inventory
from process_demand import process_demand
from process_business_forecast import process_business_forecast
from utils import get_db_engine

def setup_logging():
    """Setup comprehensive logging configuration"""
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
        handlers=[
            logging.StreamHandler(),
            logging.FileHandler(f'control_tower_pipeline_{datetime.now().strftime("%Y%m%d_%H%M%S")}.log')
        ]
    )

def validate_prerequisites():
    """Validate that all required components are available"""
    logging.info("Validating prerequisites...")
    
    import os
    from utils import FORMS_FOLDER
    
    if not os.path.exists(FORMS_FOLDER):
        logging.warning(f"Forms folder '{FORMS_FOLDER}' not found. Some data may not be processed.")
    
    try:
        engine = get_db_engine()
        with engine.connect() as conn:
            conn.execute("SELECT 1")
        logging.info("✓ Database connection successful")
    except Exception as e:
        logging.error(f"✗ Database connection failed: {e}")
        raise
    
    try:
        from utils import get_blob_service_client
        blob_service_client = get_blob_service_client()
        containers = blob_service_client.list_containers()
        logging.info("✓ Azure Blob Storage connection successful")
    except Exception as e:
        logging.error(f"✗ Azure Blob Storage connection failed: {e}")
        raise

def run_pipeline_step(step_function, step_name):
    """Execute a pipeline step with error handling and timing"""
    logging.info(f"🚀 Starting {step_name}...")
    start_time = time.time()
    
    try:
        step_function()
        elapsed_time = time.time() - start_time
        logging.info(f"✅ {step_name} completed successfully in {elapsed_time:.2f}s")
        return True
    except Exception as e:
        elapsed_time = time.time() - start_time
        logging.error(f"❌ {step_name} failed after {elapsed_time:.2f}s: {e}")
        logging.error(traceback.format_exc())
        return False

def main():
    """Main pipeline orchestrator"""
    setup_logging()
    
    logging.info("🏁 Starting Control Tower Data Processing Pipeline")
    logging.info("=" * 60)
    
    pipeline_start_time = time.time()
    
    try:
        validate_prerequisites()
        
        pipeline_steps = [
            (process_product_group, "Product Group Processing"),
            (process_product, "Product Processing"),
            (process_location, "Location Processing"),
            (process_product_location, "Product-Location Processing"),
            (process_supplier, "Supplier Processing"),
            (process_inventory, "Inventory Processing"),
            (process_demand, "Demand Processing"),
            (process_business_forecast, "Business Forecast Processing")
        ]
        
        successful_steps = 0
        failed_steps = []
        
        for step_function, step_name in pipeline_steps:
            success = run_pipeline_step(step_function, step_name)
            if success:
                successful_steps += 1
            else:
                failed_steps.append(step_name)
            time.sleep(2)
        
        total_time = time.time() - pipeline_start_time
        logging.info("=" * 60)
        logging.info("🏁 PIPELINE EXECUTION SUMMARY")
        logging.info(f"📊 Successful steps: {successful_steps}/{len(pipeline_steps)}")
        
        if failed_steps:
            logging.error(f"❌ Failed steps: {', '.join(failed_steps)}")
            logging.error("💥 Pipeline completed with errors")
            return 1
        else:
            logging.info("🎉 All pipeline steps completed successfully!")
            logging.info(f"⏱️  Total pipeline execution time: {total_time:.2f}s ({total_time/60:.2f} minutes)")
            return 0
            
    except Exception as e:
        logging.error(f"💥 Critical pipeline error: {e}")
        logging.error(traceback.format_exc())
        return 1
    finally:
        try:
            engine = get_db_engine()
            engine.dispose()
            logging.info("🔧 Database connections cleaned up")
        except Exception:
            pass

def run_selective_pipeline(steps_to_run):
    """
    Run a selective pipeline with specific steps
    
    Args:
        steps_to_run (list): List of step names to run
            Options: ['product_group', 'product', 'location', 'location_hierarchy', 'product_location', 'supplier']
    """
    setup_logging()
    
    step_mapping = {
        'product_group': (process_product_group, "Product Group Processing"),
        'product': (process_product, "Product Processing"),
        'location': (process_location, "Location Processing"),
        'product_location': (process_product_location, "Product-Location Processing"),
        'supplier': (process_supplier, "Supplier Processing"),
        'inventory': (process_inventory, "Inventory Processing"),
        'demand': (process_demand, "Demand Processing"),
        'business_forecast': (process_business_forecast, "Business Forecast Processing")
    }
    
    logging.info(f"🔄 Running selective pipeline: {', '.join(steps_to_run)}")
    
    pipeline_start_time = time.time()
    
    try:
        validate_prerequisites()
        
        successful_steps = 0
        for step in steps_to_run:
            if step in step_mapping:
                step_function, step_name = step_mapping[step]
                success = run_pipeline_step(step_function, step_name)
                if success:
                    successful_steps += 1
                time.sleep(2)
            else:
                logging.warning(f"⚠️ Unknown step: {step}")
        
        total_time = time.time() - pipeline_start_time
        logging.info(f"✅ Selective pipeline completed: {successful_steps}/{len(steps_to_run)} steps successful")
        logging.info(f"⏱️  Total execution time: {total_time:.2f}s")
        
    except Exception as e:
        logging.error(f"💥 Selective pipeline failed: {e}")
        return 1

if __name__ == "__main__":
    import sys
    import argparse
    
    parser = argparse.ArgumentParser(description='Control Tower Data Processing Pipeline')
    parser.add_argument('--steps', nargs='+', 
                    choices=['product_group', 'product', 'location', 'location_hierarchy', 
                            'product_location', 'supplier', 'inventory', 'demand', 'business_forecast'],
                    help='Run specific pipeline steps')
    parser.add_argument('--validate-only', action='store_true',
                       help='Only validate prerequisites without running pipeline')
    
    args = parser.parse_args()
    
    if args.validate_only:
        setup_logging()
        try:
            validate_prerequisites()
            logging.info("✅ All prerequisites validated successfully")
            sys.exit(0)
        except Exception as e:
            logging.error(f"❌ Prerequisite validation failed: {e}")
            sys.exit(1)
    elif args.steps:
        exit_code = run_selective_pipeline(args.steps)
        sys.exit(exit_code)
    else:
        exit_code = main()
        sys.exit(exit_code)