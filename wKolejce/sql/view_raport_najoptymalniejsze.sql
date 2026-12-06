create or alter function ads.fn_optimal_waiting_list
(
    @latitude decimal(9,6),
    @longitude decimal(9,6),
    @benefit_key int,
    @distance_weight decimal(5,4) = 0.4,
    @waiting_weight decimal(5,4) = 0.6
)
returns table
as
return
(
    with base_data as
    (
        select
            wl.*,
            geography::Point(
                wl.latitude,
                wl.longitude,
                4326
            ).STDistance(
                geography::Point(
                    @latitude,
                    @longitude,
                    4326
                )
            ) / 1000.0 as distance_km

        from ads.current_waiting_list as wl

        where wl.latitude is not null
            and wl.longitude is not null
            and wl.no_of_ppl_waiting is not null
            and wl.benefit_key = @benefit_key
            and wl.is_excluded_provider = 0
            and @distance_weight >= 0
            and @waiting_weight >= 0
            and (@distance_weight + @waiting_weight) = 1
    ),

    normalized_data as
    (
        select
            bd.*,

            coalesce(
                (bd.distance_km
                    - min(bd.distance_km) over ())
                / nullif(
                    max(bd.distance_km) over ()
                    - min(bd.distance_km) over (),
                    0
                ),
                0
            ) as distance_score,

            coalesce(
                cast(
                    bd.no_of_ppl_waiting
                    - min(bd.no_of_ppl_waiting) over ()
                    as float
                )
                / nullif(
                    max(bd.no_of_ppl_waiting) over ()
                    - min(bd.no_of_ppl_waiting) over (),
                    0
                ),
                0
            ) as waiting_score

        from base_data as bd
    ),

    scored_data as
    (
        select
            nd.*,

            (
                nd.distance_score * @distance_weight
                +
                nd.waiting_score * @waiting_weight
            ) as optimal_score

        from normalized_data as nd
    )

    select top (20)
        sd.*

    from scored_data as sd

    order by
        sd.optimal_score asc,
        sd.no_of_ppl_waiting asc,
        sd.distance_km asc,
        sd.ads_row_id asc
);

--wywołanie:
--select *
--from ads.fn_optimal_waiting_list(
  --  50.064650,
    --19.944980,
    --15,
   -- 0.4,
    --0.6
--)
--order by
  --  optimal_score asc,
    --no_of_ppl_waiting asc,
    --distance_km asc,
    --ads_row_id asc;