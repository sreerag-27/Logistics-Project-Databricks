-- Creating Catalog
Create catalog if not exists Logistics_Project;

-- Creating Schemas
CREATE SCHEMA IF not EXISTS Logistics_Project.Bronze;

Create schema if not exists logistics_project.Silver; 

CREATE Schema if NOT EXISTS logistics_project.Gold;

-- Creating VOLUME in BRONZE layer
Create volume if not exists Logistics_Project.Bronze.raw_files;

-- Creating Volumne in gold layer to store insights like graph
Create volume if not exists Logistics_project.gold.insights_graph;

-- Selecting the Schema.
Use  Logistics_Project.Bronze;




-- Confirming column names and types
select * from read_files ("/Volumes/logistics_project/bronze/raw_files/customers.csv", format => "csv", header => True)
order by random() limit 10;

-- 
select * from read_files ("/Volumes/logistics_project/bronze/raw_files/customers.csv", format => "csv", header => True)
where _rescued_data is not null
 limit 10;


-- Fuel_purchases Table
select * from logistics_project.bronze.fuel_purchases
where truck_id = "TRK00013";

-- 
select distinct employment_status from logistics_project.silver.drivers;

select * from logistics_project.silver.trucks limit 10;
select distinct status from logistics_project.silver.trucks limit 10;


-- --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------

-- Databricks SQL  – 10 questions

--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------

-- 1. Customer revenue contribution analysis
-- Task: Calculate each customer's contribution to total company revenue and identify customers who collectively contribute to 80% of total revenue.

create table logistics_project.gold.sql_customers_generated_80percent_revenue using delta
as
with cte as (
    select 
        c.customer_id, c.customer_name, 
        sum(l.revenue) as revenue
    from logistics_project.silver.customers c
    inner join logistics_project.silver.loads l
    on c.customer_id = l.customer_id
    group by c.customer_id,c.customer_name
),
cte2 as (
    select *,
    sum(revenue) over() as total_revenue,
    revenue * 100 / sum(revenue) over() as rev_percent
    from cte
 ),
cte3 as (
select 
    customer_id, 
    customer_name, 
    round(revenue,2) as revenue, 
    round(rev_percent,2) as revenue_percentage,
    round(sum(rev_percent) over(order by revenue desc rows between unbounded preceding and current row),2) as cumm_sum_percent
from cte2 )
select * 
from cte3 
where cumm_sum_percent - revenue_percentage < 80;

select * from logistics_project.gold.sql_customers_generated_80percent_revenue;

--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------

-- 2. Driver activity analysis
-- Task: Identify drivers who have not completed any trips during the last 60 days of available trip data.

create table logistics_project.gold.sql_drivers_not_compeleted_trips_in_last_60days using delta
 as
with cte as (
    select 
        d.driver_id,concat(d.first_name, " ", d.last_name) as full_name,
        max(t.dispatch_date) as last_trip_date_by_driver
    from logistics_project.silver.drivers d
    left join logistics_project.silver.trips t
    on d.driver_id = t.driver_id
    group by d.driver_id, concat(d.first_name, " ", d.last_name)
)
select *  from cte
where 
last_trip_date_by_driver < (select max(dispatch_date) - interval '60 day' from logistics_project.silver.trips)
or last_trip_date_by_driver is null;


select * from logistics_project.gold.sql_drivers_not_compeleted_trips_in_last_60days;

--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------

-- 3. Truck maintenance interval analysis
-- Task: Calculate the number of days between consecutive maintenance services for each truck.


select * from logistics_project.silver.maintenance_records;

create table logistics_project.gold.sql_truck_maintenance_interval_analysis
select 
    t.truck_id, 
    m.maintenance_date,
    lag(m.maintenance_date) over(partition by t.truck_id order by m.maintenance_date) as prev_maintenance_date,
    date_diff(m.maintenance_date,lag(m.maintenance_date) over(partition by t.truck_id order by m.maintenance_date)) as days_number
from logistics_project.silver.trucks t
left join logistics_project.silver.maintenance_records m
on t.truck_id = m.truck_id;



select count(*) as sql_truck_maintenance_interval_analysis_totalrows
    from 
    (select 
        t.truck_id, 
        m.maintenance_date,
        lag(m.maintenance_date) over(partition by t.truck_id order by m.maintenance_date) as prev_maintenance_date,
        date_diff(m.maintenance_date,lag(m.maintenance_date) over(partition by t.truck_id order by m.maintenance_date)) as days_number
    from logistics_project.silver.trucks t
    left join logistics_project.silver.maintenance_records m
    on t.truck_id = m.truck_id) ; -- 2920 rows


--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------

-- 4. Fuel purchase reconciliation
-- Task: Compare fuel purchased against fuel consumed during each trip and identify trips with significant differences.

create table sql_Fuel_purchase_reconciliation using delta 
as 
    with gallons_used as (
        select trip_id, truck_id, sum(fuel_gallons_used) as total_gallons_used 
        from logistics_project.silver.trips
        group by trip_id, truck_id
    ),
    gallon_purchased as (
        select trip_id, sum(gallons) total_gallons_purchased 
        from logistics_project.silver.fuel_purchases
        group by trip_id
    )
    select 
        gu.trip_id, gu.truck_id, 
        round(gu.total_gallons_used,2) as gallons_used, 
        round(gp.total_gallons_purchased,2) as gallons_purchased,
        round((gu.total_gallons_used - gp.total_gallons_purchased),2) as difference
    from gallons_used gu
    left join gallon_purchased gp
    on gu.trip_id = gp.trip_id
    order by difference desc;

--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------

-- 5. Facility detention analysis
-- Task: Analyse detention time across facilities and identify facilities with the highest detention times.

create table logistics_project.gold.sql_Facility_detention_analysis using delta
as
    select 
        d.facility_id,
        f.facility_name, f.facility_type,
        round(sum(d.detention_minutes),2) as total_detention_min,
        round(sum(d.detention_minutes)/60,2) as total_detention_hrs,
        round(sum(d.detention_minutes)/(60*24),2) as total_detention_days
    from logistics_project.silver.delivery_events d
    left join logistics_project.silver.facilities f
    on d.facility_id = f.facility_id
    group by d.facility_id, f.facility_name, f.facility_type
    order by total_detention_min desc;

--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------

-- 6.Revenue distribution
-- Task: Identify Revenue distribution by freight type and booking type and ranking in desc

select load_id, load_status, booking_type from logistics_project.silver.loads;

select distinct load_status from logistics_project.silver.loads;

select distinct primary_freight_type from logistics_project.silver.customers;


create table logistics_project.gold.sql_Revenue_distribution using delta 
as 
    with cte as (
        select 
            c.primary_freight_type,
            l.booking_type,
            round(sum(l.revenue),2) as total_revenue
        from logistics_project.silver.loads l
        join logistics_project.silver.customers c
        on l.customer_id = c.customer_id
        group by c.primary_freight_type, l.booking_type
        order by total_revenue desc
    )
    select 
        *,
        dense_rank() over(partition by primary_freight_type order by total_Revenue desc) as rank
    from cte;


--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------

-- 7. Route revenue yield analysis
-- Task: Identify routes generating the highest revenue per expected mile.

create table logistics_project.gold.sql_Route_revenue_yield_analysis using delta as 
with cte as (
    select
        route_id,
        max(base_rate_per_mile) as per_mile_rate,
        max(typical_distance_miles) as typical_distance_miles
    from logistics_project.silver.routes
    group by route_id
),
cte2 as (
    Select 
        route_id,
        count(load_id) as load_cnt,
        sum(revenue) as tot_revenue
    from logistics_project.silver.loads
    group by route_id
)
select 
   c1.route_id,
   c1.per_mile_rate,
   c2.load_cnt,
   c1.typical_distance_miles,
   c2.tot_revenue as total_Revenue,
   c1.typical_distance_miles  * c2.load_cnt as total_expected_miles,
   round(c2.tot_revenue / 
    nullif(c1.typical_distance_miles*c2.load_cnt,0),
    2) as revenue_per_expected_mile
from cte c1
inner join cte2 c2
on c1.route_id = c2.route_id
order by revenue_per_expected_mile Desc;


--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------

-- 8. Driver safety incident rate analysis
-- Task: Calculate the safety incident rate per 100 trips for each home terminal.

create table logistics_project.gold.sql_incident_rate_by_home_terminal using delta
as
    with inci_cnt as (
        select 
            d.home_terminal,
            count(s.incident_id) as incident_count
        from logistics_project.silver.safety_incidents s
        left join logistics_project.silver.drivers d 
        on s.driver_id = d.driver_id
        group by d.home_terminal
    ),
    trip_cnt as (
    select 
            d.home_terminal,
            count(t.trip_id) as trip_count
        from logistics_project.silver.trips t
        left join logistics_project.silver.drivers d 
        on t.driver_id = d.driver_id
        group by d.home_terminal
    )
    select i.home_terminal,
        i.incident_count,
        t.trip_count,
        round(i.incident_count * 100 / nullif(t.trip_count,0) ,2) as incident_rate
    from inci_cnt i
    join trip_cnt t
    on i.home_terminal = t.home_terminal
    order by incident_rate desc;


--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------

-- 9. Trailer utilization analysis
-- Task: Analyse trailer usage and identify trailers that have never been assigned to a trip.


-- Method 1: Identify total number of trips by each trailer, if trailer id is null then that trailer has assigned 0 trips.
select 
    tr.trailer_id,
    count(ti.trip_id) as trips_cnt_by_trailerid
from logistics_project.silver.trailers tr
left join logistics_project.silver.trips ti
on tr.trailer_id = ti.trailer_id
group by tr.trailer_id
order by tr.trailer_id asc;


-- Method 2: to identity trailer that are not assigned any trips.
select 
    tr.trailer_id,
    ti.trailer_id
from logistics_project.silver.trailers tr
left join logistics_project.silver.trips ti
on tr.trailer_id = ti.trailer_id
where  ti.trailer_id is null
order by tr.trailer_id asc;


--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------

-- 10. Actual versus scheduled transit time analysis
-- Task: Calculate the actual transit duration for each trip and compare it with the scheduled transit duration.

create table logistics_project.gold.sql_actual_vs_scheduled_transit_time_analysis using delta 
as 
    with cte as (
        select 
            t.trip_id, t.dispatch_date,
            date(d.scheduled_datetime), date(d.actual_datetime),
            r.typical_transit_days,
            timestampdiff(day, t.dispatch_date, d.actual_datetime) as actual_transit_day
        from logistics_project.silver.trips t
        left join logistics_project.silver.delivery_events d
        on t.trip_id = d.trip_id
        left join logistics_project.silver.loads l
        on d.load_id = l.load_id
        left join logistics_project.silver.routes r
        on r.route_id = l.route_id
        where d.event_type = "Delivery" 
    )
    SELECT * from cte where actual_transit_day > typical_transit_days;

--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------

-- Driver license masking

select distinct len(license_number) from logistics_project.silver.drivers;

select license_number from logistics_project.silver.drivers;

select * from logistics_project.silver.drivers;


-- Masking query
select 
    license_number,
    concat(left(license_number,2),"XXXX", right(license_number,5))
from logistics_project.silver.drivers;

-- Dynamic masking
create table logistics_project.gold.sql_masked_license_number using delta as 
    select 
        concat(first_name, " ", last_name) as full_name,
        license_number, 
        case when len(license_number) = 11 then concat(left(license_number,2),"XXXX", right(license_number,5)) 
            when len(license_number) = 12 then concat(left(license_number,2),"XXXXX", right(license_number,5))
            end as drivers_license_masked 
    from logistics_project.silver.drivers;


select right(license_number,4), count(license_number) as cnt
from logistics_project.silver.drivers
group by right(license_number,4)
order by cnt desc;

--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------

-- Min date and MAX date from all date columns in the tables

select * from logistics_project.information_schema.columns
where table_schema = 'silver' and (data_type = "DATE" or  data_type = "TIMESTAMP") ;


--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------

-- Power BI cross checking

select * from logistics_project.silver.routes;

select route_id, sum(typical_transit_days) from  logistics_project.silver.routes
 group by route_id order by sum(typical_transit_days) desc;

select driver_id , sum(actual_distance_miles)as sum_dist from logistics_project.silver.trips
where driver_id is not null
group by driver_id
order by sum_dist desc;

select tr.make, count(tp.trip_id) from logistics_project.silver.trips tp
left join logistics_project.silver.trucks tr
on tp.truck_id = tr.truck_id
group by tr.make
order by count(tp.trip_id)  desc;


select l.booking_type,count(c.customer_id) from logistics_project.silver.loads l
left join logistics_project.silver.customers c
on l.customer_id = c.customer_id
group by l.booking_type
