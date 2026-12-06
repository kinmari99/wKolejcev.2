create or alter function ads.fn_nearest_waiting_list
(
    @latitude decimal(9,6),
    @longitude decimal(9,6),
    @benefit_key int
)
returns table
as
return
(
    select top (20)
        wl.*,
        cast(d.distance_m / 1000.0
            as decimal(12,3)) as distance_km

    from ads.current_waiting_list as wl

    cross apply
    (
        select geography::Point(
            wl.latitude,
            wl.longitude,
            4326
        ).STDistance(
            geography::Point(
                @latitude,
                @longitude,
                4326
            )
        ) as distance_m
    ) as d

    where wl.latitude is not null
        and wl.longitude is not null
        and wl.benefit_key = @benefit_key
        and wl.is_available = 1
        and wl.is_excluded_provider = 0

    order by
        d.distance_m asc,
        wl.days_to_first_available asc,
        wl.ads_row_id asc
);


--wywołanie:
--select *
--from ads.fn_nearest_waiting_list(
  --  50.064650,  -- latitude
    --19.944980,  -- longitude
    --15         -- benefit_key
--)
--order by distance_km asc;

--wywołanie z backendu:
--select *
--from ads.fn_nearest_waiting_list(
  --  @latitude,
    --@longitude,
    --@benefit_key
--)
--order by
  --  distance_km asc,
    --days_to_first_available asc,
    --ads_row_id asc;