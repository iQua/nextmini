#!/usr/bin/env python3
"""
This script inserts two sequential flows from node1 to node2, waiting for the first flow
to complete before inserting the second flow.
"""

import sys
import time
from typing import Optional, List, Tuple
import psycopg2
from rich.console import Console
from rich.table import Table
from rich.panel import Panel
from rich.live import Live

FLOW_TIMEOUT = 60


class FlowDatabase:
    """Database connection and operations for flows table."""

    def __init__(self):
        """Initialize database connection using same credentials as dashboard.py"""
        try:
            self.connection = psycopg2.connect(
                user="pgusr",
                password="pgpwrd",
                host="127.0.0.1",
                port="5432",
                database="nextmini"
            )
            self.connection.autocommit = True
        except psycopg2.Error as e:
            print(f"Error connecting to database: {e}")
            sys.exit(1)

    def get_all_flows(self) -> List[Tuple]:
        cursor = self.connection.cursor()
        try:
            query = """
                SELECT id, src_node_id, dst_node_id, flow_len_type,
                       flow_len_bytes, flow_len_duration, flow_rate,
                       flow_weight, is_finished
                FROM flows
                ORDER BY id ASC
            """
            cursor.execute(query)
            return cursor.fetchall()
        except psycopg2.Error as e:
            print(f"Error fetching flows: {e}")
            return []
        finally:
            cursor.close()

    def is_flow_finished(self, flow_id: int) -> bool:
        """Check if a specific flow has finished"""
        cursor = self.connection.cursor()
        try:
            query = "SELECT is_finished FROM flows WHERE id = %s"
            cursor.execute(query, (flow_id,))
            result = cursor.fetchone()
            return result[0] if result else False
        except psycopg2.Error as e:
            print(f"Error checking flow status: {e}")
            return False
        finally:
            cursor.close()

    def insert_flow(self, src_node_id: int, dst_node_id: int, flow_len_type: str,
                   flow_len_bytes: Optional[int] = None, flow_len_duration: Optional[float] = None,
                   flow_rate: Optional[int] = None, flow_weight: Optional[int] = None) -> Optional[int]:
        """Insert a new flow into the database."""
        cursor = self.connection.cursor()
        try:
            if flow_len_type not in ['bytes', 'duration']:
                print("Error: flow_len_type must be 'bytes' or 'duration'")
                return None

            if flow_len_type == 'bytes' and flow_len_bytes is None:
                print("Error: flow_len_bytes must be provided when flow_len_type is 'bytes'")
                return None

            if flow_len_type == 'duration' and flow_len_duration is None:
                print("Error: flow_len_duration must be provided when flow_len_type is 'duration'")
                return None

            query = """
                INSERT INTO flows (src_node_id, dst_node_id, flow_len_type,
                                 flow_len_bytes, flow_len_duration, flow_rate,
                                 flow_weight, is_finished)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                RETURNING id
            """

            cursor.execute(query, (
                src_node_id, dst_node_id, flow_len_type,
                flow_len_bytes, flow_len_duration, flow_rate,
                flow_weight, False
            ))

            flow_id = cursor.fetchone()[0]
            return flow_id

        except psycopg2.Error as e:
            print(f"Error inserting flow: {e}")
            return None
        finally:
            cursor.close()

    def close(self):
        if self.connection:
            self.connection.close()


def create_flow(src_node_id: int, dst_node_id: int, is_bytes: bool = True,
                flow_len: Optional[int] = 1000000, duration: Optional[float] = None,
                flow_weight: Optional[int] = 1) -> dict:
    """Create a flow specification"""
    flow_type = 'bytes' if is_bytes else 'duration'

    flow = {
        'src_node_id': src_node_id,
        'dst_node_id': dst_node_id,
        'flow_len_type': flow_type,
        'flow_rate': None,  # Not setting flow_rate as requested
        'flow_weight': flow_weight
    }

    if is_bytes:
        flow['flow_len_bytes'] = flow_len
        flow['flow_len_duration'] = None
    else:
        flow['flow_len_bytes'] = None
        flow['flow_len_duration'] = duration or 5.0  # Default to 5 seconds if not specified

    return flow


def display_flows(flows: List[Tuple], console: Console) -> Table:
    """Create a table displaying flows information"""
    table = Table(title="Flows Table")
    table.add_column("ID", justify="center", style="cyan")
    table.add_column("Source Node", justify="center", style="green")
    table.add_column("Dest Node", justify="center", style="green")
    table.add_column("Type", justify="center", style="magenta")
    table.add_column("Bytes", justify="right", style="blue")
    table.add_column("Duration (s)", justify="right", style="blue")
    table.add_column("Rate (bps)", justify="right", style="yellow")
    table.add_column("Weight", justify="right", style="yellow")
    table.add_column("Finished", justify="center", style="red")

    if not flows:
        table.add_row("No flows found", "", "", "", "", "", "", "", "")
        return table

    for flow in flows:
        (flow_id, src_node_id, dst_node_id, flow_len_type,
         flow_len_bytes, flow_len_duration, flow_rate,
         flow_weight, is_finished) = flow

        table.add_row(
            str(flow_id),
            str(src_node_id),
            str(dst_node_id),
            flow_len_type,
            str(flow_len_bytes) if flow_len_bytes is not None else "-",
            str(flow_len_duration) if flow_len_duration is not None else "-",
            str(flow_rate) if flow_rate is not None else "-",
            str(flow_weight) if flow_weight is not None else "-",
            "✓" if is_finished else "✗"
        )

    return table


def wait_for_flow(db: FlowDatabase, flow_id: int, console: Console) -> bool:
    # Failed flows stay unfinished in the database. Bound each wait independently.
    start = time.monotonic()
    with Live(console=console, refresh_per_second=2) as live:
        while True:
            if db.is_flow_finished(flow_id):
                return True
            elapsed = time.monotonic() - start
            if elapsed >= FLOW_TIMEOUT:
                return False
            table = display_flows(db.get_all_flows(), console)
            live.update(Panel.fit(
                table, title=f"Waiting for flow {flow_id}", subtitle=f"Elapsed: {elapsed:.2f}s"
            ))
            time.sleep(min(0.5, FLOW_TIMEOUT - elapsed))


def main():
    console = Console()
    db = FlowDatabase()
    try:
        console.clear()
        console.print(Panel("Sequential Flow Test: node1->node2", style="bold green"))
        console.print("The second flow starts after the first finishes.\n")
        for size in (2_000_000_000, 3_000_000_000):
            flow_id = db.insert_flow(**create_flow(1, 2, flow_len=size))
            if not flow_id:
                console.print("[bold red]Failed to insert flow.[/bold red]")
                return 1

            console.print(f"Inserted flow {flow_id} from node 1 to node 2 ({size:,} bytes).")
            if not wait_for_flow(db, flow_id, console):
                console.print(f"[bold red]Flow {flow_id} did not finish within {FLOW_TIMEOUT} seconds.[/bold red]")
                return 1
            console.print(f"[bold green]Flow {flow_id} completed.[/bold green]")

        console.print(Panel.fit(display_flows(db.get_all_flows(), console), title="Final Flow Status"))
        return 0
    finally:
        db.close()


if __name__ == "__main__":
    sys.exit(main())
